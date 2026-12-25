"""Human PI governance, Decision A-G triggers, 8-section briefs, and reply ingestion.

Implements D41, D42, INV-02, and INV-04 using the Python 3.10+ standard library only:
- Evaluates Decision A through Decision G triggers deterministically.
- Writes the 8-section '【需要PI参与的科学决策】' brief immediately upon any branch hitting
  a PI boundary, displaying blocked branch tasks alongside continuing independent tasks.
- Renders real runtime Gemini / Claude / Codex statuses with zero absent-agent fabrication.
- Validates all 8 required sections and enforces the 1..3 question cap.
- Separates informational/choice replies (Decision A/B/C -> ANSWERED vs DEFERRED, never
  marking unrun tasks completed) from fail-closed authorization gates (Decision D/E/F/G ->
  APPROVED vs REJECTED vs UNCLEAR, with action- and target-scoped grants).
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from .dag import DAGScheduler
from .ledgers import LedgerStore
from .models import (
    Availability,
    BudgetLimits,
    CandidateVerdict,
    DecisionCategory,
    PIDecisionRecord,
    PIDecisionValidationError,
    ProjectStatus,
    ReplySource,
    sha256_bytes,
    utc_now_iso,
)
from .privacy_guard import scan_text_for_privacy_leaks
from .state import StateStore, atomic_write_bytes, atomic_write_json, submit_control_command

REQUIRED_BRIEF_SECTIONS_8: tuple[str, ...] = (
    "## 一、当前已发现什么",
    "## 二、现在为什么需要您的判断",
    "## 三、候选方案",
    "## 四、三个 Agent 的实际意见",
    "## 五、当前仍然存在的争议",
    "## 六、综合建议及理由",
    "## 七、需要您回答的问题",
    "## 八、不同决定会导致什么后续研究",
)

DECISION_CATEGORY_DESCRIPTIONS: dict[str, str] = {
    DecisionCategory.DECISION_A.value: (
        "关键现场或实验背景知识缺失，直接决定独立样本单位、构念定义或研究设计识别条件。"
    ),
    DecisionCategory.DECISION_B.value: (
        "存在两个及以上均通过硬门槛但资源投入路径不同的候选方向，且低成本预检无法进一步淘汰。"
    ),
    DecisionCategory.DECISION_C.value: (
        "模型间或独立否证阶段存在现有本地数据与证据无法解决的关键科学或识别分歧。"
    ),
    DecisionCategory.DECISION_D.value: (
        "下一步需要突破当前计算/调用预算、启用计量付费接口、补充野外采样或引入未授权外部服务。"
    ),
    DecisionCategory.DECISION_E.value: (
        "原有研究主线未能通过 KEEP 门槛或核心事前假设触发停止条件，需决定是否转向或终止。"
    ),
    DecisionCategory.DECISION_F.value: (
        "正式进入 Phase 9 研究方案冻结（RESEARCH_DESIGN_v01.md）或开启一次性预留验证集（holdout）。"
    ),
    DecisionCategory.DECISION_G.value: (
        "涉及不可逆或对外操作（如外发敏感行级记录、含未公开特征的外部检索、对外导出或跨系统传输）。"
    ),
}

INFORMATIONAL_DECISION_CATEGORIES: frozenset[str] = frozenset(
    {
        DecisionCategory.DECISION_A.value,
        DecisionCategory.DECISION_B.value,
        DecisionCategory.DECISION_C.value,
    }
)

AUTHORIZATION_GATE_CATEGORIES: frozenset[str] = frozenset(
    {
        DecisionCategory.DECISION_D.value,
        DecisionCategory.DECISION_E.value,
        DecisionCategory.DECISION_F.value,
        DecisionCategory.DECISION_G.value,
    }
)

# Decision G has NO blanket default grants; it grants ONLY its explicitly requested_grants (R2-P0-2).
DEFAULT_CATEGORY_GRANTS: dict[str, list[str]] = {
    DecisionCategory.DECISION_A.value: ["FIELD_CONTEXT_CONFIRMED"],
    DecisionCategory.DECISION_B.value: ["PATH_SELECTED"],
    DecisionCategory.DECISION_C.value: ["DISPUTE_ADJUDICATED"],
    DecisionCategory.DECISION_D.value: ["BUDGET_EXPAND"],
    DecisionCategory.DECISION_E.value: ["DIRECTION_PIVOT_APPROVED"],
    DecisionCategory.DECISION_F.value: ["DESIGN_FREEZE"],
    DecisionCategory.DECISION_G.value: [],
}

_REFUSAL_OPTION_RE = re.compile(
    r"(?:^|[_:\s-])(?:hold|hold_budget|proceed_falsify|no_expand|keep|keep_cap|stop|reject|rejected|"
    r"refuse|refused|deny|denied|cancel|baseline|abort|defer|deferred|暂缓|拒绝|不执行|维持|终止)(?:$|[_:\s-])",
    re.IGNORECASE,
)
_APPROVAL_OPTION_RE = re.compile(
    r"(?:^|[_:\s-])(?:approve|approved|authorize|authorized|expand|extend|extend_budget|allow|yes|confirm|select)(?:$|[_:\s-])",
    re.IGNORECASE,
)
_BARE_INFO_DEFER_RE = re.compile(
    r"^\s*(?:hold|option[_\s-]*hold|opt[_\s-]*hold|stop|defer|pause|wait|not\s+yet|暂缓|暂停|等待|终止)\b[\s.,;!?。，；]*$",
    re.IGNORECASE,
)
_AUTH_NEGATION_OR_REFUSAL_RE = re.compile(
    r"(?:^\s*(?:no|nope|stop|hold)\b|"
    r"\b(?:no|nope)\s*(?:[,;:.]|$)|"
    r"\b(?:no)\s+(?:approve|approval|export|unlock|freeze|holdout|consent|expansion|execution|budget|sharing)\b|"
    r"\b(?:not|never|don't|do\s+not|cannot|can't|won't|reject(?:ed)?|refuse(?:d)?|"
    r"deny|denied|disallow(?:ed)?|disapprove[sd]?|oppose[ds]?|opposition|suspend(?:ed)?|suspension|"
    r"veto(?:ed)?|object(?:ed|ion)?|hold\s+(?:for\s+now|off|on|the|this|budget)|cancel(?:led)?|abort(?:ed)?|"
    r"withhold|withheld|withholding|declin(?:e|ed|es|ing)|refrain|revoke[sd]?|rescind(?:ed)?|"
    r"forbid(?:den)?|prohibit(?:ed)?|wait|defer(?:red)?|postpone|delay|"
    r"unapproved|unauthorized|keep\s+(?:the\s+)?(?:cap|limit|baseline)|proceed[_\s]+falsify)\b|"
    r"(?:^|[,;])\s*(?:hold|stop)\b|"
    r"不批准|不同意|不授权|不开启|不冻结|不导出|不执行|不扩充|不允许|不准|不许|不行|未批准|不予|不要|不可|不能|禁止|取消|撤回|反对|中止|否决|驳回|暂不|暂缓|暂时|拒绝|维持|等待|延后|终止|"
    r"^\s*否(?:[，,。\s]|$))",
    re.IGNORECASE,
)
# D-P0-13: an authorizing clause must itself be a first-person/imperative affirmative, not third-party narration
_AUTH_AFFIRMATIVE_START_RE = re.compile(
    r"(?:^\s*(?:(?:yes|ok|okay|sure)\b[\s,:;-]*)?(?:(?:i|we)\s+(?:hereby\s+)?)?"
    r"(?:approve[sd]?|approval\s+granted|confirm(?:ed)?|authori[sz]e[sd]?|allow(?:ed)?|grant(?:ed)?|accept(?:ed)?|"
    r"proceed|go\s+ahead|select(?:ed)?|unlock|expand|extend|yes|ok|okay)\b|"
    r"^\s*(?:(?:是的|好的|好|可以)[，,\s]*)?(?:我|我们)?(?:同意|批准|确认|授权|允许|通过|开启|冻结|扩充))",
    re.IGNORECASE,
)
_HOLDOUT_ONLY_WITHHOLD_CLAUSE_RE = re.compile(
    r"^\s*(?:but\s+|and\s+|但|不过)?(?:please\s+)?(?:(?:do\s+not|don't|not|never)\s+(?:unlock|open)\s+(?:the\s+)?holdout(?:\s+yet|\s+now|\s+for\s+now)?|"
    r"(?:暂不|不要|不)(?:开启|打开|解锁)(?:预留验证集|验证集|holdout))\s*$",
    re.IGNORECASE,
)
_INLINE_HOLDOUT_WITHHOLD_SUFFIX_RE = re.compile(
    r"[,，]\s*(?:(?:but\s+|and\s+)?(?:please\s+)?(?:do\s+not|don't|not|never)\s+(?:unlock|open)\s+(?:the\s+)?holdout(?:\s+yet|\s+now|\s+for\s+now)?|"
    r"(?:但|不过)?(?:暂不|不要|不)(?:开启|打开|解锁)(?:预留验证集|验证集|holdout))\s*$",
    re.IGNORECASE,
)
_AUTH_POSITIVE_APPROVAL_RE = re.compile(
    r"(?:\b(?:yes|approve|approved|confirm|confirmed|proceed|select|selected|accept|accepted|"
    r"authorize|authorized|allow|allowed|grant|granted|expand|extend)\b|"
    r"同意|批准|确认|通过|允许|授权|开启|冻结|扩充)",
    re.IGNORECASE,
)
_AUTH_INTERROGATIVE_OR_CONDITIONAL_RE = re.compile(
    r"(?:[?？]|"
    r"\b(?:can\s+you|could\s+you|would\s+you|should\s+(?:i|we|you)|do\s+you|did\s+you|"
    r"is\s+(?:this|it|that)|are\s+(?:we|you|they)|whether\b|what\s+if\b|how\s+do\b|"
    r"please\s+explain|clarify\s+whether|"
    r"may\b|might\b|could\s+we\b|would\b|should\b|tomorrow\b|later\b|until\b|awaiting\b|"
    r"following\b|committee\b|board\b|supervisor\b|sponsor\b|upon\b|receipt\b|clearance\b|"
    r"if\b|when\b|once\b|after\b|only\s+(?:if|after|when|once)\b|unless\b|provided\s+that\b|assuming\b|"
    r"subject\s+to\b|contingent\s+on\b|"
    r"pending\b)|"
    r"是否|能否|可否|要不要|好吗|对吗|行吗|可以吗|是不是|能不能|可不可以|为什么|请问|"
    r"可能|也许|或许|明天|稍后|等待|待定|委员会|"
    r"如果|假如|若是|只要|除非|仅当|一旦|通过后|签字后|审核后|批准后|待.{1,24}后|等.{1,24}后|在.{1,24}前提下)",
    re.IGNORECASE,
)


def classify_pi_reply_disposition(
    reply_text: str,
    chosen_option: str | None = None,
    *,
    category: str | DecisionCategory | None = None,
    explicit_approved: bool | None = None,
    unlock_holdout: bool | None = None,
) -> tuple[str, bool]:
    """Classify a PI reply into structured disposition + approval boolean (R2-P0-2, R2-P1-12, D-P0-13).

    - Informational/choice categories (Decision A/B/C): substantive replies like
      'No, litter was only removed in 2022' return ('ANSWERED', True); explicit HOLD/DEFER
      returns ('DEFERRED', False).
    - Authorization gates (Decision D/E/F/G): fail CLOSED! Contradictions between explicit_approved,
      chosen_option, and reply_text, mixed approve+cancel clauses, third-party/modal/conditional
      statements, and questions return ('UNCLEAR', False) and never auto-approve.
    """
    cat_val = category.value if isinstance(category, DecisionCategory) else str(category or "").strip()
    is_informational = cat_val in INFORMATIONAL_DECISION_CATEGORIES

    opt_str = str(chosen_option or "").strip()
    text = str(reply_text or "").strip()

    if is_informational:
        if explicit_approved is not None:
            if explicit_approved and (
                (opt_str and _REFUSAL_OPTION_RE.search(opt_str)) or (text and _BARE_INFO_DEFER_RE.match(text))
            ):
                return ("UNCLEAR", False)
            return ("ANSWERED", True) if explicit_approved else ("DEFERRED", False)
        if not text:
            return ("DEFERRED", False)
        if opt_str and _REFUSAL_OPTION_RE.search(opt_str):
            return ("DEFERRED", False)
        if _BARE_INFO_DEFER_RE.match(text):
            return ("DEFERRED", False)
        return ("ANSWERED", True)

    # Authorization gate (Decision D, E, F, G, or unspecified gate): fail closed!
    has_refusal_opt = bool(opt_str and not opt_str.upper().startswith("SELECT:") and _REFUSAL_OPTION_RE.search(opt_str))
    has_positive_opt = bool(opt_str and not opt_str.upper().startswith("SELECT:") and _APPROVAL_OPTION_RE.search(opt_str))
    has_conditional_or_q = bool(text and _AUTH_INTERROGATIVE_OR_CONDITIONAL_RE.search(text))

    clauses = [cl.strip() for cl in re.split(r"[;；\n.!。！]+", text) if cl.strip()] if text else []
    has_refusal_clause = False
    has_pure_positive_clause = False
    for cl in clauses:
        cl_eval = cl
        if cat_val == DecisionCategory.DECISION_F.value and unlock_holdout is False:
            if _HOLDOUT_ONLY_WITHHOLD_CLAUSE_RE.match(cl_eval):
                # Explicitly withholding holdout unlock while approving Decision F design freeze (unlock_holdout=False)
                continue
            cl_eval = _INLINE_HOLDOUT_WITHHOLD_SUFFIX_RE.sub("", cl_eval).strip()
            if not cl_eval:
                continue
        if _AUTH_NEGATION_OR_REFUSAL_RE.search(cl_eval):
            has_refusal_clause = True
        elif _AUTH_POSITIVE_APPROVAL_RE.search(cl_eval) and _AUTH_AFFIRMATIVE_START_RE.search(cl_eval):
            has_pure_positive_clause = True

    # Contradiction check across explicit_approved, chosen_option, and reply_text (D-P0-13)!
    if explicit_approved is not None:
        if explicit_approved:
            if (
                has_refusal_opt
                or has_refusal_clause
                or has_conditional_or_q
                or not (has_pure_positive_clause or has_positive_opt)
            ):
                return ("UNCLEAR", False)
            return ("APPROVED", True)
        if has_positive_opt or (has_pure_positive_clause and not has_refusal_clause):
            return ("UNCLEAR", False)
        return ("REJECTED", False)

    if not text:
        return ("REJECTED", False)

    if has_refusal_opt and has_pure_positive_clause:
        return ("UNCLEAR", False)
    if has_refusal_opt:
        return ("REJECTED", False)

    if has_refusal_clause and has_pure_positive_clause:
        return ("UNCLEAR", False)
    if has_refusal_clause:
        return ("REJECTED", False)

    if has_conditional_or_q:
        return ("UNCLEAR", False)

    if has_pure_positive_clause or has_positive_opt:
        return ("APPROVED", True)

    return ("UNCLEAR", False)


def validate_pi_brief(
    markdown_text: str,
    *,
    available_agents: dict[str, Any] | None = None,
) -> None:
    """Validate the 8-section PI brief format, 1..3 question cap, and zero absent-agent fabrication."""
    if not isinstance(markdown_text, str) or "【需要PI参与的科学决策】" not in markdown_text:
        raise PIDecisionValidationError("PI brief must include header '【需要PI参与的科学决策】'.")

    leaks = scan_text_for_privacy_leaks(markdown_text)
    if leaks:
        raise PIDecisionValidationError(f"Privacy check failed on PI decision brief: {leaks[0]}")

    lines = markdown_text.splitlines()
    heading_line_indices: dict[str, list[int]] = {h: [] for h in REQUIRED_BRIEF_SECTIONS_8}
    for l_idx, raw_ln in enumerate(lines):
        stripped_ln = raw_ln.strip()
        if stripped_ln in heading_line_indices:
            heading_line_indices[stripped_ln].append(l_idx)
        elif re.match(r"^##\s+", stripped_ln):
            raise PIDecisionValidationError(
                f"PI brief contains unexpected or non-canonical section heading '{stripped_ln}' (must have exact 8 sections, D-P1-11)."
            )

    line_positions: list[int] = []
    for heading in REQUIRED_BRIEF_SECTIONS_8:
        hits = heading_line_indices[heading]
        if not hits:
            raise PIDecisionValidationError(f"PI brief missing required section heading: '{heading}'.")
        if len(hits) > 1:
            raise PIDecisionValidationError(f"PI brief contains duplicate section heading: '{heading}'.")
        line_positions.append(hits[0])

    if line_positions != sorted(line_positions):
        raise PIDecisionValidationError("PI brief sections 一 through 八 must appear in exact sequential order.")

    section_bodies: list[str] = []
    for s_idx, h_line in enumerate(line_positions):
        end_line = line_positions[s_idx + 1] if (s_idx + 1) < len(line_positions) else len(lines)
        body_txt = "\n".join(lines[h_line + 1 : end_line]).strip()
        if not body_txt:
            raise PIDecisionValidationError(
                f"PI brief section '{REQUIRED_BRIEF_SECTIONS_8[s_idx]}' cannot have an empty body."
            )
        section_bodies.append(body_txt)

    sec7_body = section_bodies[6]
    sec7_nonempty = [ln.strip() for ln in sec7_body.splitlines() if ln.strip()]
    numbered_qs: list[str] = []
    for ln in sec7_nonempty:
        m_num = re.match(r"^(?:\d+[\.\)、]|[-*]\s*Q\d+[:\s\.\)]*)\s*(.*)$", ln)
        if m_num:
            q_body = m_num.group(1).strip()
            if len(q_body) < 3:
                raise PIDecisionValidationError(
                    f"Section 七 numbered item '{ln}' lacks substantive question text (D-P1-11)."
                )
            numbered_qs.append(ln)
    unnumbered_extra_qs = [
        ln
        for ln in sec7_nonempty
        if not re.match(r"^(?:\d+[\.\)、]|[-*]\s*Q\d+)", ln)
    ]
    if unnumbered_extra_qs:
        raise PIDecisionValidationError(
            "Section 七 contains unnumbered item(s); all PI questions must be numbered 1..3."
        )
    if not (1 <= len(numbered_qs) <= 3):
        raise PIDecisionValidationError(
            f"Section 七 must contain between 1 and 3 concrete questions for the PI; found {len(numbered_qs)}."
        )

    sec4_body = section_bodies[3]
    for label in ("Gemini", "Claude", "Codex"):
        if label not in sec4_body:
            raise PIDecisionValidationError(
                f"Section 四 must explicitly report runtime status or recorded position for {label}."
            )

    if available_agents:
        absence_markers = (
            "未参与",
            "未出席",
            "无意见记录",
            "尚未产生",
            "ABSENT",
            "NOT_PARTICIPATING",
            "did not participate",
        )
        for agent_key, display in (("gemini", "Gemini"), ("claude", "Claude"), ("codex", "Codex")):
            meta = available_agents.get(agent_key)
            if not isinstance(meta, dict):
                continue
            is_avail = meta.get("availability") == Availability.AVAILABLE.value
            has_outputs_field = "outputs" in meta
            outputs_cnt = int(meta.get("outputs", 0))
            has_session = bool(meta.get("has_completed_session"))
            # Currently unavailable agents lacking a verified completed session for this branch MUST be marked absent (D-P1-10)!
            must_be_absent = (not is_avail and not has_session) or (
                has_outputs_field and outputs_cnt == 0 and not has_session
            )
            if must_be_absent:
                agent_lines = [
                    ln for ln in sec4_body.splitlines() if display.lower() in ln.lower()
                ]
                if not agent_lines:
                    raise PIDecisionValidationError(
                        f"INV-04 violation: zero-output/unavailable agent '{agent_key}' must be explicitly marked absent in Section 四."
                    )
                for ln in agent_lines:
                    rhs = ln.split(":", 1)[1] if ":" in ln else (ln.split("：", 1)[1] if "：" in ln else ln)
                    if not any(marker in rhs for marker in absence_markers):
                        raise PIDecisionValidationError(
                            f"INV-04 violation: line mentioning zero-output/absent agent '{agent_key}' lacks absence marker in Section 四."
                        )


class PIGovernance:
    """Deterministic Decision A-G manager, 8-section brief writer, and PI reply recorder."""

    def __init__(
        self,
        workspace_root: Path,
        state_store: StateStore | None = None,
        ledgers: LedgerStore | None = None,
    ) -> None:
        self.workspace_root = Path(workspace_root)
        self.ledgers = ledgers or (state_store.ledgers if state_store is not None else LedgerStore(self.workspace_root))
        self.state_store = state_store or StateStore(self.workspace_root, self.ledgers)
        self.pi_dir = self.workspace_root / "07_PI_DECISIONS"

    @property
    def pending_brief_path(self) -> Path:
        return self.pi_dir / "PENDING_DECISIONS.md"

    @property
    def history_path(self) -> Path:
        return self.pi_dir / "DECISION_HISTORY.md"

    @staticmethod
    def _expand_figure_target_aliases(workspace_root: Path, raw_targets: set[str]) -> set[str]:
        """Resolve a figure identifier to all unambiguous workspace-relative and abbreviated aliases (NEW D-R3-P0-01)."""
        expanded = {str(t).strip() for t in raw_targets if str(t).strip()}
        if not expanded:
            return expanded
        fig_roots = [
            workspace_root / "05_PILOT_EXPERIMENTS" / "figures",
            workspace_root / "09_HANDOFF" / "figures",
        ]
        bundles: list[tuple[str, str, str]] = []
        leaf_counts: dict[str, int] = {}
        for froot in fig_roots:
            if not froot.is_dir():
                continue
            seen_dirs: set[Path] = set()
            for member_p in sorted(froot.rglob("*")):
                if member_p.is_symlink() or not member_p.is_file():
                    continue
                if member_p.name in {"data.csv", "figure.svg", "figure.png", "plot.py", "caption.md", "statistics.csv", "conclusion.md"}:
                    bdir = member_p.parent
                    if bdir in seen_dirs:
                        continue
                    seen_dirs.add(bdir)
                    rel_dir = bdir.relative_to(workspace_root).as_posix()
                    fig_rel_id = bdir.relative_to(froot).as_posix()
                    bundles.append((rel_dir, fig_rel_id, bdir.name))
                    leaf_counts[bdir.name] = leaf_counts.get(bdir.name, 0) + 1

        matched_bundles: list[set[str]] = []
        for rel_dir, fig_rel_id, leaf_name in bundles:
            b_aliases = {rel_dir, fig_rel_id}
            if leaf_counts.get(leaf_name, 0) == 1:
                b_aliases.add(leaf_name)
            if expanded & b_aliases:
                matched_bundles.append(b_aliases)
        if len(matched_bundles) == 1:
            expanded |= matched_bundles[0]
        elif not bundles:
            # Workspace figure dir not materialized yet: expand deterministic prefix <-> relative ID when unambiguous
            for tok in list(expanded):
                for pref in ("05_PILOT_EXPERIMENTS/figures/", "09_HANDOFF/figures/"):
                    if tok.startswith(pref) and len(tok) > len(pref):
                        expanded.add(tok[len(pref) :])
        return expanded

    @staticmethod
    def check_authorization(
        ledgers: LedgerStore,
        *,
        category: str | DecisionCategory,
        required_grant: str | None = None,
        target_id: str | None = None,
        target_aliases: set[str] | list[str] | tuple[str, ...] | None = None,
        project_id: str | None = None,
    ) -> dict[str, Any] | None:
        """Return the latest matching settled PI decision ONLY if approved, scoped to project_id, and granting required_grant (R2-P0-2, R3-P1-4, NEW D-R3-P0-01)."""
        cat_val = category.value if isinstance(category, DecisionCategory) else str(category).strip()
        effective_pid = str(project_id or "").strip()
        explicit_pid_supplied = bool(effective_pid)
        if not effective_pid:
            state_path = ledgers.workspace_root / "00_PROJECT" / "RESEARCH_STATE.json"
            if state_path.is_file():
                try:
                    st_disk = json.loads(state_path.read_text(encoding="utf-8"))
                    if isinstance(st_disk, dict):
                        effective_pid = str(st_disk.get("project_id") or "").strip()
                except (OSError, json.JSONDecodeError):
                    effective_pid = ""

        target_set: set[str] = set()
        if target_id is not None and str(target_id).strip():
            target_set.add(str(target_id).strip())
        for al_item in (target_aliases or ()):
            s_al = str(al_item).strip()
            if s_al:
                target_set.add(s_al)
        if cat_val == DecisionCategory.DECISION_G.value and required_grant == "FIGURE_EXPORT" and target_set:
            target_set = PIGovernance._expand_figure_target_aliases(ledgers.workspace_root, target_set)

        for dec in reversed(ledgers.read_all("decisions")):
            if dec.get("category") != cat_val or dec.get("status") != "SETTLED":
                continue

            dec_pid = str(dec.get("project_id") or "").strip()
            if effective_pid:
                if dec_pid and dec_pid != effective_pid:
                    continue
                if not dec_pid and explicit_pid_supplied:
                    continue

            q_ids = [str(x).strip() for x in (dec.get("question_ids") or []) if str(x).strip()]
            has_scope_key = isinstance(dec.get("scope_ids"), list)
            scope_ids = [str(x).strip() for x in (dec.get("scope_ids") or []) if str(x).strip()]
            requested_scope_ids = [str(x).strip() for x in (dec.get("requested_scope_ids") or []) if str(x).strip()]
            req_grants_on_rec = [str(x).strip() for x in (dec.get("requested_grants") or []) if str(x).strip()]
            grants_on_rec = dec.get("authorizes") if isinstance(dec.get("authorizes"), list) else None

            # Evaluate all canonical & unambiguous figure aliases in ONE reverse-chronological pass so a later refusal
            # on ANY alias immediately supersedes an older approval on another alias (D-P0-12, NEW D-R3-P0-01)!
            if cat_val == DecisionCategory.DECISION_G.value:
                if required_grant is not None:
                    relevant_grant = (
                        (grants_on_rec is not None and required_grant in grants_on_rec)
                        or (required_grant in req_grants_on_rec)
                    )
                    if not relevant_grant:
                        continue
                approved_targets = set(scope_ids) if has_scope_key else set(q_ids)
                declared_targets = approved_targets | set(requested_scope_ids)
                if target_id is not None or target_set:
                    if not target_set or not (declared_targets & target_set):
                        continue
                    if not (approved_targets & target_set):
                        return None
                elif required_grant == "FIGURE_EXPORT" and not declared_targets:
                    continue
            else:
                declared_targets = set(scope_ids) if has_scope_key else set(q_ids)
                if target_id is not None or target_set:
                    if has_scope_key and not declared_targets:
                        continue
                    if declared_targets and not (declared_targets & target_set):
                        continue

            if "approved" in dec:
                is_approved = dec.get("approved") is True
            else:
                _, is_approved = classify_pi_reply_disposition(
                    str(dec.get("pi_reply_verbatim") or ""),
                    dec.get("chosen_option"),
                    category=cat_val,
                )
            disp_u = str(dec.get("disposition") or "").upper()
            if not is_approved or disp_u in {"REJECTED", "DEFERRED", "UNCLEAR"}:
                return None

            if required_grant is not None:
                if grants_on_rec is not None:
                    if required_grant not in grants_on_rec:
                        return None
                else:
                    if cat_val == DecisionCategory.DECISION_G.value:
                        return None
                    chosen_u = str(dec.get("chosen_option") or "").upper()
                    if required_grant == "HOLDOUT_OPEN" and "UNLOCK_HOLDOUT:TRUE" not in chosen_u:
                        return None
            return dec
        return None

    def _allocate_decision_id(self, state: dict[str, Any]) -> str:
        existing_ledger = self.ledgers.read_all("decisions")
        known_ids: set[str] = {
            str(r.get("decision_id"))
            for r in existing_ledger
            if r.get("decision_id")
        }
        for item in state.get("pending_pi_decisions", []):
            if isinstance(item, dict) and item.get("decision_id"):
                known_ids.add(str(item["decision_id"]))
        seq = len(known_ids) + 1
        while f"DEC-{seq:03d}" in known_ids:
            seq += 1
        return f"DEC-{seq:03d}"

    @staticmethod
    def evaluate_trigger_category(
        *,
        missing_field_knowledge: bool = False,
        divergent_gate_passing_options: bool = False,
        unresolved_load_bearing_dispute: bool = False,
        exceeds_budget_or_paid_resource: bool = False,
        major_direction_pivot_or_refuted: bool = False,
        entering_confirmatory_or_holdout: bool = False,
        irreversible_or_external_action: bool = False,
    ) -> DecisionCategory | None:
        """Map deterministic runtime conditions to Decision A-G priority order."""
        if irreversible_or_external_action:
            return DecisionCategory.DECISION_G
        if entering_confirmatory_or_holdout:
            return DecisionCategory.DECISION_F
        if missing_field_knowledge:
            return DecisionCategory.DECISION_A
        if exceeds_budget_or_paid_resource:
            return DecisionCategory.DECISION_D
        if major_direction_pivot_or_refuted:
            return DecisionCategory.DECISION_E
        if unresolved_load_bearing_dispute:
            return DecisionCategory.DECISION_C
        if divergent_gate_passing_options:
            return DecisionCategory.DECISION_B
        return None

    def format_agent_opinions_section(
        self,
        state: dict[str, Any],
        agent_opinions: dict[str, dict[str, str] | str] | None = None,
        *,
        question_ids: list[str] | None = None,
    ) -> str:
        """Render Section 四 strictly from real runtime agent availability and version-bound verified source sentences (INV-04, D-P1-10)."""
        avail_map = state.get("available_agents") or {}
        opinions = agent_opinions or {}
        target_q_set = {str(q).strip().upper() for q in (question_ids or []) if str(q).strip()}
        sessions = state.get("agent_sessions") if isinstance(state.get("agent_sessions"), list) else []
        branch_refs_by_agent: dict[str, set[str]] = {"gemini": set(), "claude": set(), "codex": set()}
        valid_refs_by_agent: dict[str, set[str]] = {"gemini": set(), "claude": set(), "codex": set()}
        all_known_refs: dict[str, str] = {}

        current_q_versions: dict[str, int] = {}
        for cq in state.get("candidate_questions") or []:
            if isinstance(cq, dict) and cq.get("question_id"):
                q_up_k = str(cq["question_id"]).strip().upper()
                try:
                    current_q_versions[q_up_k] = int(cq.get("estimand_version", 1) or 1)
                except (TypeError, ValueError):
                    current_q_versions[q_up_k] = 1

        def _ref_matches_branch_and_version(ref_id: str, sess_qid: str = "", sess_ver: Any = None) -> bool:
            if not target_q_set:
                return True
            matched_qs: set[str] = set()
            if sess_qid:
                if sess_qid.upper() not in target_q_set:
                    return False
                matched_qs.add(sess_qid.upper())
            else:
                mentioned_qs = {m.upper() for m in re.findall(r"\bQ\d+\b", ref_id, re.IGNORECASE)}
                if not mentioned_qs or not (mentioned_qs & target_q_set):
                    return False
                matched_qs = mentioned_qs & target_q_set

            for mq in matched_qs:
                cur_v = current_q_versions.get(mq, 1)
                if sess_ver is not None:
                    try:
                        if isinstance(sess_ver, bool) or int(sess_ver) != cur_v:
                            return False
                    except (TypeError, ValueError):
                        return False
                elif cur_v > 1:
                    # Revised estimand (v > 1) requires explicit matching estimand_version on the session (D-P1-10)!
                    return False
            return True

        def _read_workspace_ref_text(rel_p: str) -> str:
            rel_s = str(rel_p or "").strip()
            if not rel_s:
                return ""
            try:
                cand_p = (self.workspace_root / rel_s).resolve()
                cand_p.relative_to(self.workspace_root.resolve())
                if cand_p.is_file() and not cand_p.is_symlink():
                    return cand_p.read_text(encoding="utf-8", errors="replace")
            except (OSError, ValueError):
                return ""
            return ""

        def _normalize_complete_statement(raw_clause: str) -> str:
            s = re.sub(r"^\s*(?:[-*•]+|\d+[.)、])\s*", "", raw_clause.strip())
            s = re.sub(r"""^['"`“”‘’]+|['"`“”‘’]+$""", "", s).strip()
            s = re.sub(r"[.!?;。！？；\s]+$", "", s).strip()
            s = re.sub(r"\s+", " ", s)
            return s.casefold()

        def _verify_opinion_matches_source(pos_txt: str, src_txt: str) -> bool:
            """Require exact complete sentence/clause parity with source text; forbid arbitrary substring or word-overlap matching (D-P1-10)."""
            p_norm = _normalize_complete_statement(pos_txt)
            if not p_norm or not src_txt.strip():
                return False
            label_prefix_re = re.compile(
                r"^(?:position|stance|recommendation|verdict|opinion|assessment|结论|立场|建议|意见)\s*[:：]\s*",
                re.IGNORECASE,
            )
            p_unlabeled = _normalize_complete_statement(label_prefix_re.sub("", pos_txt.strip()))
            for raw_seg in re.split(r"[\r\n.!?;。！？；]+", src_txt):
                seg_norm = _normalize_complete_statement(raw_seg)
                if not seg_norm:
                    continue
                if p_norm == seg_norm or (p_unlabeled and p_unlabeled == seg_norm):
                    return True
                stripped_lbl = label_prefix_re.sub("", re.sub(r"^\s*(?:[-*•]+|\d+[.)、])\s*", "", raw_seg.strip()))
                seg_rhs = _normalize_complete_statement(stripped_lbl)
                if seg_rhs and (p_norm == seg_rhs or (p_unlabeled and p_unlabeled == seg_rhs)):
                    return True
            return False

        ref_content_by_id: dict[str, str] = {}
        for sess in sessions:
            if isinstance(sess, dict) and sess.get("status") == "COMPLETED":
                ag_name = str(sess.get("agent_name") or sess.get("agent") or "").strip().lower()
                sid = str(sess.get("task_id") or sess.get("session_id") or "").strip()
                s_qid = str(sess.get("question_id") or "").strip()
                s_ver = sess.get("estimand_version")
                if ag_name and sid:
                    valid_refs_by_agent.setdefault(ag_name, set()).add(sid)
                    all_known_refs[sid] = ag_name
                    sess_txt = str(sess.get("output_text") or sess.get("summary") or "").strip()
                    if not sess_txt:
                        for p_key in ("raw_log_relpath", "output_relpath", "artifact_relpath"):
                            if sess.get(p_key):
                                sess_txt = _read_workspace_ref_text(str(sess[p_key]))
                                if sess_txt:
                                    break
                    if sess_txt:
                        ref_content_by_id[sid] = sess_txt
                    if _ref_matches_branch_and_version(sid, s_qid, s_ver):
                        branch_refs_by_agent.setdefault(ag_name, set()).add(sid)

        agent_origin_qs: dict[str, set[str]] = {"gemini": set(), "claude": set(), "codex": set()}
        for cand_q in state.get("candidate_questions") or []:
            if isinstance(cand_q, dict) and cand_q.get("question_id"):
                q_up = str(cand_q["question_id"]).strip().upper()
                for src_ag in ("gemini", "claude", "codex"):
                    if src_ag in str(cand_q.get("source") or "").lower() or any(
                        str(sid_x).lower().startswith(f"{src_ag}:")
                        for sid_x in (cand_q.get("source_idea_ids") or [])
                    ):
                        agent_origin_qs[src_ag].add(q_up)

        # Frozen Phase 2 proposals belong exclusively to initial estimand_version == 1 (D-P1-10)
        all_target_qs_at_v1 = all(current_q_versions.get(tq, 1) == 1 for tq in target_q_set)
        fp_props = ((state.get("frozen_proposals") or {}).get("proposals") or {})
        for ag_k, fp_meta in fp_props.items():
            ag_norm = str(ag_k).strip().lower()
            if isinstance(fp_meta, dict) and fp_meta.get("frozen_relpath") and fp_meta.get("status") in {"FROZEN", "LATE_FROZEN"}:
                rel_ref = str(fp_meta["frozen_relpath"])
                valid_refs_by_agent.setdefault(ag_norm, set()).add(rel_ref)
                all_known_refs[rel_ref] = ag_norm
                fp_txt = _read_workspace_ref_text(rel_ref)
                if fp_txt:
                    ref_content_by_id[rel_ref] = fp_txt
                if all_target_qs_at_v1 and (
                    not target_q_set
                    or bool(agent_origin_qs.get(ag_norm, set()) & target_q_set)
                    or (fp_txt and any(qt in fp_txt.upper() for qt in target_q_set))
                ):
                    branch_refs_by_agent.setdefault(ag_norm, set()).add(rel_ref)

        lines: list[str] = []

        for key, label in (("gemini", "Gemini"), ("claude", "Claude"), ("codex", "Codex")):
            meta = avail_map.get(key) if isinstance(avail_map.get(key), dict) else {}
            avail = str(meta.get("availability") or Availability.NOT_AUTHORIZED.value)
            transport = str(meta.get("transport") or "none")
            model_id = str(meta.get("verified_model") or meta.get("model") or "unspecified")
            outputs_cnt = int(meta.get("outputs", 0))
            agent_refs = valid_refs_by_agent.get(key, set())
            branch_refs = branch_refs_by_agent.get(key, set())
            has_real_output = (outputs_cnt > 0) or bool(agent_refs)

            op_entry = opinions.get(key)
            if avail != Availability.AVAILABLE.value and not agent_refs:
                if outputs_cnt == 0:
                    lines.append(
                        f"- **{label}** (`{avail}`): 未参与（当前真实状态 `{avail}`，无模型输出记录，绝不代拟意见）。"
                    )
                else:
                    lines.append(
                        f"- **{label}** (`{avail}`): 未参与（当前状态 `{avail}`，无针对本分支的已验证会话来源，拒绝无出处归因）。"
                    )
                continue

            if not has_real_output:
                lines.append(
                    f"- **{label}** (`{transport}` / `{model_id}`, `{avail}`): 当前分支尚未产生该模型的输出记录（未参与本项裁决）。"
                )
                continue

            if op_entry is None or (isinstance(op_entry, str) and not op_entry.strip()):
                if avail == Availability.AVAILABLE.value:
                    lines.append(
                        f"- **{label}** (`{transport}` / `{model_id}`, `{avail}`): 当前分支尚未产生该模型的专门意见记录（未参与本项裁决）。"
                    )
                else:
                    lines.append(
                        f"- **{label}** (`{avail}`): 未参与（状态 `{avail}`，无本项意见记录）。"
                    )
                continue

            if isinstance(op_entry, dict):
                pos = str(op_entry.get("position") or "").strip()
                raw_src = str(op_entry.get("source_ref") or "").strip()
                if not raw_src:
                    lines.append(
                        f"- **{label}** (`{avail}`): 未参与（未提供可核验的本分支来源引用 `source_ref`，拒绝无出处归因）。"
                    )
                    continue
                # Only admit registered completed agent_sessions or v1 sealed frozen_proposals; reject unregistered workspace files (D-P1-10)!
                if raw_src not in all_known_refs or all_known_refs[raw_src] != key or raw_src not in branch_refs:
                    lines.append(
                        f"- **{label}** (`{avail}`): 未参与（无与该模型、当前分支及当前 estimand 版本匹配的已注册意见来源，拒绝未注册文件或跨分支引用）。"
                    )
                    continue
                if not pos:
                    lines.append(f"- **{label}** (`{avail}`): 未参与（无已记录立场）。")
                    continue
                verified_src_txt = ref_content_by_id.get(raw_src, "")
                if not _verify_opinion_matches_source(pos, verified_src_txt):
                    lines.append(
                        f"- **{label}** (`{avail}`): 未参与（来源 `{raw_src}` 未包含或不支持所供立场表述，拒绝未经核实的立场归因）。"
                    )
                    continue
                lines.append(f"- **{label}** (`{transport}` / `{model_id}` | 来源 `{raw_src}`): {pos}")
            else:
                # Reject unreferenced plain-string opinions regardless of current availability so positions always carry verified provenance (D-P1-10)!
                lines.append(
                    f"- **{label}** (`{transport}` / `{model_id}`, `{avail}`): 未参与（未提供带 `source_ref` 的可验证分支记录，绝不代拟意见）。"
                )

        return "\n".join(lines)

    def _compute_figure_scope_digests(self, scope_targets: list[str]) -> dict[str, str]:
        """Compute immutable SHA-256 digests of data.csv across all canonical & unambiguous figure aliases (D-P0-15, NEW D-R3-P0-01)."""
        digests: dict[str, str] = {}
        if not scope_targets:
            return digests
        fig_roots = [
            self.workspace_root / "05_PILOT_EXPERIMENTS" / "figures",
            self.workspace_root / "09_HANDOFF" / "figures",
        ]
        target_set = {str(t).strip() for t in scope_targets if str(t).strip()}
        bundles: list[tuple[Path, str, str, str]] = []
        leaf_counts: dict[str, int] = {}
        for froot in fig_roots:
            if not froot.is_dir():
                continue
            for data_csv in sorted(froot.rglob("data.csv")):
                if data_csv.is_symlink() or not data_csv.is_file():
                    continue
                bdir = data_csv.parent
                rel_dir = bdir.relative_to(self.workspace_root).as_posix()
                fig_rel_id = bdir.relative_to(froot).as_posix()
                bundles.append((data_csv, rel_dir, fig_rel_id, bdir.name))
                leaf_counts[bdir.name] = leaf_counts.get(bdir.name, 0) + 1
        for data_csv, rel_dir, fig_rel_id, leaf_name in bundles:
            unambig_leaf = leaf_counts.get(leaf_name, 0) == 1
            b_aliases = {rel_dir, fig_rel_id} | ({leaf_name} if unambig_leaf else set())
            if target_set & b_aliases:
                d_sha = sha256_bytes(data_csv.read_bytes())
                digests[rel_dir] = d_sha
                digests[fig_rel_id] = d_sha
                if unambig_leaf:
                    digests[leaf_name] = d_sha
        return digests

    def render_brief_markdown(
        self,
        record: PIDecisionRecord,
        state: dict[str, Any],
        *,
        findings_text: str,
        why_needed_text: str | None = None,
        agent_opinions: dict[str, dict[str, str] | str] | None = None,
        disputes_text: str = "当前无额外跨模型附加争议，核心待决点见上文。",
        recommendation_text: str = "依据现有证据与资源约束如实并列各候选方案及保守基线（HOLD / KEEP），不预设倾向单一选项，请结合现场前提与投入边界裁定。",
        consequences_text: str | None = None,
        requested_grants: list[str] | None = None,
        scope_ids: list[str] | None = None,
        scope_data_sha256: dict[str, str] | None = None,
    ) -> str:
        """Build a validated 8-section Chinese/bilingual PI decision brief displaying exact grants & scope (D-P0-12)."""
        q_scope = ", ".join(record.question_ids) if record.question_ids else "GLOBAL"
        blocked_str = ", ".join(record.blocked_tasks) if record.blocked_tasks else "无（仅阻塞当前确认动作）"
        continuing_str = (
            ", ".join(record.continuing_tasks)
            if record.continuing_tasks
            else "无其他待运行并行任务（当前队列已排空，等待 PI 回复）"
        )
        eff_grants = [
            str(g).strip()
            for g in (requested_grants if requested_grants is not None else DEFAULT_CATEGORY_GRANTS.get(record.category, []))
            if str(g).strip()
        ]
        eff_scopes = [
            str(s).strip()
            for s in (scope_ids if scope_ids is not None else (record.question_ids or []))
            if str(s).strip()
        ]
        grants_display = ", ".join(eff_grants) if eff_grants else "NONE"
        scopes_display = ", ".join(eff_scopes) if eff_scopes else "NONE"
        digest_extra = ""
        if scope_data_sha256:
            d_parts = [f"{k}:{v[:16]}..." for k, v in sorted(scope_data_sha256.items())]
            digest_extra = f"\n- **绑定数据摘要（Bound Data SHA-256）**：`{', '.join(d_parts)}`"

        why_body = (
            why_needed_text.strip()
            if why_needed_text and why_needed_text.strip()
            else f"触发 `{record.category}`：{DECISION_CATEGORY_DESCRIPTIONS.get(record.category, record.summary)}"
        )

        opt_lines: list[str] = []
        for idx, opt in enumerate(record.options, start=1):
            oid = str(opt.get("option_id") or f"Option_{idx}")
            title = str(opt.get("label") or opt.get("title") or oid)
            desc = str(opt.get("description") or "").strip()
            cost = str(opt.get("cost_or_risk") or "低成本/可逆").strip()
            opt_lines.append(f"- **{oid}（{title}）**：{desc}（资源与风险：{cost}）")
        if not any(
            kw in "\n".join(opt_lines).upper()
            for kw in ("HOLD", "KEEP", "STOP", "保守", "不执行", "暂缓")
        ):
            opt_lines.append("- **Option_Baseline（保守基线：HOLD / 不执行）**：保持现有状态不变，不开启额外资源或高风险步骤。")

        sec4 = self.format_agent_opinions_section(state, agent_opinions, question_ids=record.question_ids)
        q_lines = [f"{i}. {q.strip()}" for i, q in enumerate(record.questions_for_pi, start=1) if q.strip()]

        if consequences_text and consequences_text.strip():
            conseq_body = consequences_text.strip()
        else:
            conseq_lines: list[str] = []
            for idx, opt in enumerate(record.options, start=1):
                oid = str(opt.get("option_id") or f"Option_{idx}")
                eff = str(opt.get("consequence") or opt.get("description") or "按所选分支更新任务调度并记录审计轨迹。").strip()
                conseq_lines.append(f"- 若选择 **{oid}** -> {eff}")
            conseq_lines.append("- 未收到明确回复前 -> 阻塞分支保持暂停，系统绝不把沉默或超时视为自动批准。")
            conseq_body = "\n".join(conseq_lines)

        md = (
            f"# 【需要PI参与的科学决策】 `{record.decision_id}` · `{record.category}` · `{q_scope}`\n\n"
            f"- **触发阶段**：`{record.phase}` | **创建时间（UTC）**：`{record.created_utc}`\n"
            f"- **申请授权动作（Requested Grants）**：`{grants_display}` | **授权目标范围（Requested Targets）**：`{scopes_display}`{digest_extra}\n"
            f"- **暂停等待本决策的分支任务**：`{blocked_str}`\n"
            f"- **后台继续推进的独立任务**：`{continuing_str}`\n\n"
            f"## 一、当前已发现什么\n"
            f"{findings_text.strip() or record.summary}\n\n"
            f"## 二、现在为什么需要您的判断\n"
            f"{why_body}\n\n"
            f"## 三、候选方案\n"
            f"{chr(10).join(opt_lines)}\n\n"
            f"## 四、三个 Agent 的实际意见\n"
            f"{sec4}\n\n"
            f"## 五、当前仍然存在的争议\n"
            f"{disputes_text.strip()}\n\n"
            f"## 六、综合建议及理由\n"
            f"{recommendation_text.strip()}\n\n"
            f"## 七、需要您回答的问题\n"
            f"{chr(10).join(q_lines)}\n\n"
            f"## 八、不同决定会导致什么后续研究\n"
            f"{conseq_body}\n"
        )
        avail_for_val: dict[str, Any] = {}
        raw_avail = state.get("available_agents") or {}
        rec_q_set = {str(q).strip().upper() for q in (record.question_ids or []) if str(q).strip()}
        completed_ag_set: set[str] = set()
        for s in state.get("agent_sessions") or []:
            if isinstance(s, dict) and s.get("status") == "COMPLETED":
                ag_s = str(s.get("agent_name") or s.get("agent") or "").strip().lower()
                if not ag_s:
                    continue
                if not rec_q_set:
                    completed_ag_set.add(ag_s)
                else:
                    sq_s = str(s.get("question_id") or "").strip().upper()
                    tid_q_hits = {m.upper() for m in re.findall(r"\bQ\d+\b", str(s.get("task_id") or ""), re.IGNORECASE)}
                    if (sq_s and sq_s in rec_q_set) or (not sq_s and bool(tid_q_hits & rec_q_set)):
                        completed_ag_set.add(ag_s)
        for ak, av in raw_avail.items():
            if isinstance(av, dict):
                acopy = dict(av)
                if str(ak).lower() in completed_ag_set:
                    acopy["has_completed_session"] = True
                avail_for_val[ak] = acopy
        validate_pi_brief(md, available_agents=avail_for_val or None)
        return md

    def _preview_blocked_and_continuing(
        self,
        state: dict[str, Any],
        blocked_root_tasks: list[str] | None,
        continuing_tasks_hint: list[str] | None,
        scheduler: DAGScheduler | None,
    ) -> tuple[list[str], list[str]]:
        if not blocked_root_tasks:
            return [], list(continuing_tasks_hint or [])
        roots = [str(t) for t in blocked_root_tasks if str(t).strip()]
        if scheduler is not None and hasattr(scheduler, "nodes") and isinstance(getattr(scheduler, "nodes"), dict):
            nodes_map: dict[str, Any] = getattr(scheduler, "nodes")
            to_block: list[str] = []
            queue = list(roots)
            seen: set[str] = set()
            while queue:
                cur = queue.pop(0)
                if cur in seen:
                    continue
                seen.add(cur)
                if cur in nodes_map:
                    to_block.append(cur)
                    for nid, nobj in nodes_map.items():
                        deps = getattr(nobj, "depends_on", []) or []
                        if cur in deps and nid not in seen:
                            queue.append(nid)
            cont = [
                nid
                for nid, nobj in nodes_map.items()
                if nid not in seen and getattr(nobj, "status", "") in {"PENDING", "READY", "RUNNING"}
            ]
            return to_block, (list(continuing_tasks_hint) if continuing_tasks_hint else cont)

        pend_list = [str(t) for t in state.get("pending_tasks", []) if str(t) not in set(roots)]
        return roots, (list(continuing_tasks_hint) if continuing_tasks_hint else pend_list)

    def raise_decision(
        self,
        state: dict[str, Any],
        *,
        category: str | DecisionCategory,
        summary: str,
        questions_for_pi: list[str],
        options: list[dict[str, Any]],
        question_ids: list[str] | None = None,
        requested_grants: list[str] | None = None,
        scope_ids: list[str] | None = None,
        blocked_root_tasks: list[str] | None = None,
        continuing_tasks_hint: list[str] | None = None,
        scheduler: DAGScheduler | None = None,
        findings_text: str | None = None,
        why_needed_text: str | None = None,
        agent_opinions: dict[str, dict[str, str] | str] | None = None,
        disputes_text: str | None = None,
        recommendation_text: str | None = None,
        consequences_text: str | None = None,
    ) -> tuple[PIDecisionRecord, str]:
        """Immediately persist a Decision A-G brief with explicit requested_grants & scope_ids (D42, R2-P0-2)."""
        cat_val = category.value if isinstance(category, DecisionCategory) else str(category).strip()
        valid_cats = {c.value for c in DecisionCategory}
        if cat_val not in valid_cats:
            raise PIDecisionValidationError(f"Invalid decision category '{cat_val}'. Expected Decision A..G.")

        clean_qs = [str(q).strip() for q in questions_for_pi if str(q).strip()]
        if not (1 <= len(clean_qs) <= 3):
            raise PIDecisionValidationError(
                f"PI decision brief requires 1 to 3 concrete questions; received {len(clean_qs)}."
            )

        decision_id = self._allocate_decision_id(state)
        phase = str(state.get("current_phase", "PHASE_0_INIT"))

        preview_blocked, preview_continuing = self._preview_blocked_and_continuing(
            state,
            blocked_root_tasks,
            continuing_tasks_hint,
            scheduler,
        )
        clean_req_grants = [
            str(g).strip()
            for g in (requested_grants if requested_grants is not None else DEFAULT_CATEGORY_GRANTS.get(cat_val, []))
            if str(g).strip()
        ]
        clean_scope_ids = [
            str(s).strip()
            for s in (scope_ids if scope_ids is not None else (question_ids or []))
            if str(s).strip() and str(s).strip() != "*"
        ]
        bound_fig_digests: dict[str, str] = {}
        if cat_val == DecisionCategory.DECISION_G.value or "FIGURE_EXPORT" in clean_req_grants:
            bound_fig_digests = self._compute_figure_scope_digests(clean_scope_ids)

        per_dec_relpath = f"07_PI_DECISIONS/{decision_id}.md"
        record = PIDecisionRecord(
            decision_id=decision_id,
            category=cat_val,
            phase=phase,
            question_ids=list(question_ids or []),
            blocked_tasks=preview_blocked,
            continuing_tasks=preview_continuing,
            summary=summary.strip(),
            options=list(options),
            questions_for_pi=clean_qs,
            brief_relpath="07_PI_DECISIONS/PENDING_DECISIONS.md",
            status="PENDING",
        )

        brief_md = self.render_brief_markdown(
            record,
            state,
            findings_text=findings_text or summary,
            why_needed_text=why_needed_text,
            agent_opinions=agent_opinions,
            disputes_text=disputes_text or "待 PI 结合现场条件与投入边界裁定。",
            recommendation_text=(
                recommendation_text
                or "依据现有证据与资源约束如实并列各候选方案及 HOLD/KEEP 保守基线，不预设单一倾向选项。"
            ),
            consequences_text=consequences_text,
            requested_grants=clean_req_grants,
            scope_ids=clean_scope_ids,
            scope_data_sha256=bound_fig_digests or None,
        )

        blocked_ids = list(preview_blocked)
        continuing_ids = list(preview_continuing)
        if scheduler is not None and blocked_root_tasks:
            blocked_ids, continuing_ids = scheduler.block_branch_on_pi(
                decision_id,
                list(blocked_root_tasks),
                state=state,
            )
            if blocked_ids != preview_blocked or (not continuing_tasks_hint and continuing_ids != preview_continuing):
                record.blocked_tasks = blocked_ids
                record.continuing_tasks = continuing_ids
                brief_md = self.render_brief_markdown(
                    record,
                    state,
                    findings_text=findings_text or summary,
                    why_needed_text=why_needed_text,
                    agent_opinions=agent_opinions,
                    disputes_text=disputes_text or "待 PI 结合现场条件与投入边界裁定。",
                    recommendation_text=(
                        recommendation_text
                        or "依据现有证据与资源约束如实并列各候选方案及 HOLD/KEEP 保守基线，不预设单一倾向选项。"
                    ),
                    consequences_text=consequences_text,
                    requested_grants=clean_req_grants,
                    scope_ids=clean_scope_ids,
                    scope_data_sha256=bound_fig_digests or None,
                )
        elif blocked_root_tasks:
            blocked_ids = [str(t) for t in blocked_root_tasks if str(t).strip()]
            pend_list = [str(t) for t in state.get("pending_tasks", [])]
            blk_list = list(state.get("blocked_tasks", []))
            for tid in blocked_ids:
                if tid in pend_list:
                    pend_list.remove(tid)
                if not any(isinstance(b, dict) and b.get("task_id") == tid for b in blk_list):
                    blk_list.append(
                        {
                            "task_id": tid,
                            "phase": phase,
                            "question_id": (question_ids[0] if question_ids else None),
                            "reason": "BLOCKED_ON_PI",
                            "decision_id": decision_id,
                        }
                    )
            state["pending_tasks"] = pend_list
            state["blocked_tasks"] = blk_list
            if not continuing_ids:
                continuing_ids = list(pend_list)

        self.pi_dir.mkdir(parents=True, exist_ok=True)
        atomic_write_bytes(self.workspace_root / per_dec_relpath, brief_md.encode("utf-8"))

        pending_dict = record.to_dict()
        pending_dict["project_id"] = str(state.get("project_id") or "")
        pending_dict["requested_grants"] = clean_req_grants
        pending_dict["scope_ids"] = clean_scope_ids
        if bound_fig_digests:
            pending_dict["scope_data_sha256"] = bound_fig_digests

        pending_list = [
            d for d in state.get("pending_pi_decisions", [])
            if isinstance(d, dict) and d.get("status", "PENDING") == "PENDING"
        ]
        pending_list.append(pending_dict)
        state["pending_pi_decisions"] = pending_list

        self._write_consolidated_pending_file(pending_list, state=state)

        rev = int((state.get("execution_disclosure") or {}).get("state_revision", 0))
        self.ledgers.append_decision(pending_dict, state_revision=rev)

        has_running = bool(state.get("running_tasks"))
        has_runnable = self._has_runnable_ready_tasks(state, scheduler)

        if not has_running and not has_runnable:
            state["project_status"] = ProjectStatus.WAITING_FOR_PI.value
            state["next_actions"] = [
                f"Review 07_PI_DECISIONS/PENDING_DECISIONS.md and respond via 'decide --decision-id {decision_id} --reply ...'."
            ]

        self.state_store.save(state)
        return record, brief_md

    def _has_runnable_ready_tasks(
        self,
        state: dict[str, Any],
        scheduler: DAGScheduler | None,
    ) -> bool:
        """Determine whether runnable READY tasks remain strictly from DAG/persisted task statuses without guessing (INV-02, D-P1-12)."""
        eff_sched = scheduler
        dag_file = self.workspace_root / "_internal" / "dag_nodes.json"
        if eff_sched is None and dag_file.is_file():
            try:
                eff_sched = (
                    DAGScheduler.load_from_workspace(self.workspace_root)
                    if hasattr(DAGScheduler, "load_from_workspace")
                    else DAGScheduler(workspace_root=self.workspace_root)
                )
            except Exception as exc_dag:
                raise PIDecisionValidationError(
                    f"Persisted DAG file '_internal/dag_nodes.json' is unreadable ({exc_dag}); "
                    "refusing to guess task readiness before changing project_status (INV-02, D-P1-12)."
                ) from exc_dag
        if eff_sched is not None:
            wait_st = eff_sched.compute_project_wait_state()
            return wait_st is None

        awaiting_host_ids: set[str] = set()
        pkt_dir = self.workspace_root / "_internal" / "host_bridge" / "packets"
        resp_dir = self.workspace_root / "_internal" / "host_bridge" / "responses"
        if pkt_dir.is_dir():
            for mf in pkt_dir.glob("*.meta.json"):
                tid_cand = mf.name[: -len(".meta.json")]
                if not (resp_dir / f"{tid_cand}.json").is_file():
                    awaiting_host_ids.add(tid_cand)
        blocked_ids = {
            str(b.get("task_id"))
            for b in (state.get("blocked_tasks") or [])
            if isinstance(b, dict) and b.get("task_id")
        }

        disc = state.get("execution_disclosure") or {}
        explicit_ready: list[str] = []
        unverified_bare_pending: list[str] = []
        for t in state.get("pending_tasks") or []:
            if isinstance(t, dict):
                tid_s = str(t.get("task_id") or "")
                tst_s = str(t.get("status") or "").upper()
                # Count READY tasks strictly separately from AWAITING_HOST tasks per INV-02 (D-P1-12)!
                if tid_s and tst_s == "READY" and tid_s not in blocked_ids and tid_s not in awaiting_host_ids:
                    explicit_ready.append(tid_s)
            else:
                tid_s = str(t).strip()
                if tid_s and tid_s not in blocked_ids and tid_s not in awaiting_host_ids:
                    unverified_bare_pending.append(tid_s)

        has_valid_ready_counter = (
            "runnable_ready_tasks" in disc
            and isinstance(disc.get("runnable_ready_tasks"), int)
            and not isinstance(disc.get("runnable_ready_tasks"), bool)
        )
        if unverified_bare_pending and not (disc.get("dag_synced") is True and has_valid_ready_counter):
            raise PIDecisionValidationError(
                f"Insufficient scheduling information for pending_tasks {unverified_bare_pending}: "
                "no DAGScheduler, persisted '_internal/dag_nodes.json', or authoritative runnable_ready_tasks count available; "
                "refusing to guess runnable READY status (INV-02, D-P1-12)."
            )

        r_raw = disc.get("runnable_ready_tasks", 0)
        ready_cnt = int(r_raw) if has_valid_ready_counter else 0
        return bool(explicit_ready) or (ready_cnt > 0)

    def _write_consolidated_pending_file(
        self,
        active_pending: list[dict[str, Any]],
        *,
        state: dict[str, Any] | None = None,
    ) -> None:
        self.pi_dir.mkdir(parents=True, exist_ok=True)
        if not active_pending:
            cleared = (
                "# 当前待决 PI 科学决策\n\n"
                "- 当前无待决 `Decision A–G` 事项（历史已裁决记录见 `DECISION_HISTORY.md`）。\n"
            )
            atomic_write_bytes(self.pending_brief_path, cleared.encode("utf-8"))
            return

        eff_state = state if isinstance(state, dict) else {}
        if not eff_state and (self.workspace_root / "00_PROJECT" / "RESEARCH_STATE.json").is_file():
            try:
                eff_state = json.loads((self.workspace_root / "00_PROJECT" / "RESEARCH_STATE.json").read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                eff_state = {}

        parts: list[str] = []
        for item in active_pending:
            did = str(item.get("decision_id", ""))
            indiv = self.pi_dir / f"{did}.md"
            if indiv.is_file():
                indiv_md = indiv.read_text(encoding="utf-8").strip()
                validate_pi_brief(indiv_md)
                parts.append(indiv_md)
            else:
                # Reconstruct full 8-section validated brief from structured record (never emit a partial 1-section stub, D-P1-11)!
                rec_obj = PIDecisionRecord.from_dict(item)
                if not rec_obj.questions_for_pi:
                    rec_obj.questions_for_pi = ["请确认是否按上述候选方案推进或保持暂缓（HOLD）？"]
                if not rec_obj.options:
                    rec_obj.options = [
                        {
                            "option_id": "Option_HOLD",
                            "label": "保守基线（HOLD）",
                            "description": "保持现有状态不变。",
                            "cost_or_risk": "零额外消耗",
                        }
                    ]
                rebuilt_md = self.render_brief_markdown(
                    rec_obj,
                    eff_state,
                    findings_text=rec_obj.summary or "待决科学决策事项。",
                    requested_grants=item.get("requested_grants"),
                    scope_ids=item.get("scope_ids"),
                    scope_data_sha256=item.get("scope_data_sha256"),
                )
                atomic_write_bytes(indiv, rebuilt_md.encode("utf-8"))
                parts.append(rebuilt_md.strip())
        consolidated = "\n\n---\n\n".join(parts) + "\n"
        atomic_write_bytes(self.pending_brief_path, consolidated.encode("utf-8"))

    def _apply_approved_budget_expansion(self, state: dict[str, Any]) -> None:
        """Expand resource_usage.limits ONLY when PI explicitly approved BUDGET_EXPAND (B-P1-11, N4)."""
        usage = state.setdefault("resource_usage", {})
        cur_limits = BudgetLimits.from_dict(
            usage.get("limits") or BudgetLimits.for_mode("Standard").to_dict()
        )
        expanded = dict(cur_limits.to_dict())
        expanded["max_agent_calls"] = max(cur_limits.max_agent_calls * 2, cur_limits.max_agent_calls + 20)
        expanded["max_wall_clock_s"] = max(cur_limits.max_wall_clock_s * 2, cur_limits.max_wall_clock_s + 3600)
        expanded["max_pilot_tests"] = max(cur_limits.max_pilot_tests * 2, cur_limits.max_pilot_tests + 4)
        expanded["falsification_reserve_calls"] = max(
            cur_limits.falsification_reserve_calls,
            int(round(expanded["max_agent_calls"] * 0.15)),
        )
        usage["limits"] = expanded
        limits_file = self.workspace_root / "00_PROJECT" / "RESOURCE_LIMITS.json"
        if limits_file.parent.is_dir():
            atomic_write_json(limits_file, expanded)

    def _ledger_has_prior_projects(self, active_pid: str) -> bool:
        if not active_pid:
            return False
        for lname in ("decisions", "tests", "evidence"):
            for r in self.ledgers.read_all(lname):
                r_pid = str(r.get("project_id") or "").strip()
                if r_pid and r_pid != active_pid:
                    return True
        return False

    def _snapshot_preregistered_holdout_plans(
        self,
        question_ids: list[str],
        *,
        project_id: str | None = None,
    ) -> tuple[dict[str, str], dict[str, dict[str, Any]]]:
        """Snapshot pre-registered holdout scripts and spec hashes scoped to project_id into Decision F (R2-P0-1, R4-P1-2)."""
        q_set = set(question_ids)
        active_pid = str(project_id or "").strip()
        has_other_pids = self._ledger_has_prior_projects(active_pid)
        scripts_map: dict[str, str] = {}
        specs_map: dict[str, dict[str, Any]] = {}
        for t in self.ledgers.read_all("tests"):
            if t.get("status") == "REGISTERED_PLAN" and t.get("partition") == "holdout":
                t_pid = str(t.get("project_id") or "").strip()
                if active_pid:
                    if t_pid and t_pid != active_pid:
                        continue
                    if not t_pid and has_other_pids:
                        continue
                qid = str(t.get("question_id") or "").strip()
                tid = str(t.get("test_id") or "").strip()
                sha = str(t.get("script_sha256") or "").strip()
                metrics = t.get("metrics") if isinstance(t.get("metrics"), dict) else {}
                if qid in q_set and tid and sha:
                    scripts_map[qid] = sha
                    specs_map[qid] = {
                        "test_id": tid,
                        "script_sha256": sha,
                        "spec_sha256": str(metrics.get("spec_sha256") or ""),
                        "plan_revision": int(t.get("plan_revision", 0)),
                        "estimand_version": int(t.get("estimand_version", 1)),
                        "multiplicity_rule": str(metrics.get("multiplicity_rule") or ""),
                        "alpha": metrics.get("alpha"),
                    }
        return scripts_map, specs_map

    def record_decision_reply(
        self,
        state: dict[str, Any],
        *,
        decision_id: str,
        reply_text: str,
        chosen_option: str | None = None,
        reply_source: str | ReplySource = ReplySource.DIRECT_TERMINAL,
        selected_question_ids: list[str] | None = None,
        deselect_question_ids: set[str] | None = None,
        scheduler: DAGScheduler | None = None,
        next_status_if_unblocked: str | None = None,
        explicit_approved: bool | None = None,
        authorizes: list[str] | None = None,
        scope_ids: list[str] | None = None,
        unlock_holdout: bool = False,
        registered_holdout_scripts: dict[str, str] | None = None,
        registered_holdout_specs: dict[str, dict[str, Any]] | None = None,
        multiplicity_rule: str = "holm_bonferroni_familywise",
        allow_gate_override: bool = False,
        error_source_independent_attested: bool = False,
    ) -> dict[str, Any]:
        """Record verbatim PI reply, structured authorization grants, and unblock branches (D42, R2-P0-2, R2-P1-12)."""
        raw_reply_text = "" if reply_text is None else str(reply_text)
        normalized_reply = raw_reply_text.strip()
        if not normalized_reply:
            raise PIDecisionValidationError(
                "PI reply cannot be empty; silence or blank input never implies approval."
            )

        src_val = reply_source.value if isinstance(reply_source, ReplySource) else str(reply_source).strip()
        valid_sources = {s.value for s in ReplySource}
        if src_val not in valid_sources:
            raise PIDecisionValidationError(
                f"Invalid reply_source '{src_val}'. Must be one of {sorted(valid_sources)}."
            )

        leaks = scan_text_for_privacy_leaks(raw_reply_text)
        if leaks:
            raise PIDecisionValidationError(f"Privacy leak detected in PI reply text: {leaks[0]}")

        pending_list = list(state.get("pending_pi_decisions", []))
        target_dict = next(
            (d for d in pending_list if isinstance(d, dict) and str(d.get("decision_id")) == decision_id),
            None,
        )
        if target_dict is None:
            raise PIDecisionValidationError(f"Active pending decision '{decision_id}' not found.")

        cat_val = str(target_dict.get("category") or "")
        disposition, is_approved = classify_pi_reply_disposition(
            normalized_reply,
            chosen_option=chosen_option,
            category=cat_val,
            explicit_approved=explicit_approved,
            unlock_holdout=(bool(unlock_holdout) if cat_val == DecisionCategory.DECISION_F.value else None),
        )

        # Fail closed on ambiguous/interrogative/conditional authorization replies: keep decision PENDING (R2-P0-2, D-P0-13)
        if disposition == "UNCLEAR":
            unclear_echo = (
                f"Ambiguous or conditional PI reply for authorization gate {decision_id} ({cat_val}); "
                "decision remains PENDING with zero grants."
            )
            target_dict["last_unclear_reply_verbatim"] = raw_reply_text
            target_dict["last_unclear_reply_utc"] = utc_now_iso()
            state["next_actions"] = [unclear_echo]
            self.state_store.save(state)
            return {
                "decision_record": {
                    **dict(target_dict),
                    "status": "PENDING",
                    "disposition": "UNCLEAR",
                    "approved": False,
                    "authorizes": [],
                },
                "disposition": "UNCLEAR",
                "approved": False,
                "status": "PENDING",
                "confirmation_echo": unclear_echo,
                "remaining_pending_count": len(
                    [d for d in pending_list if isinstance(d, dict) and d.get("status", "PENDING") == "PENDING"]
                ),
            }

        record = PIDecisionRecord.from_dict(target_dict)
        record.status = "SETTLED"
        record.settled_utc = utc_now_iso()
        record.pi_reply_verbatim = raw_reply_text
        record.chosen_option = chosen_option or normalized_reply[:120]
        record.reply_source = src_val

        stored_req_grants = [
            str(g).strip()
            for g in (
                target_dict.get("requested_grants")
                if "requested_grants" in target_dict
                else DEFAULT_CATEGORY_GRANTS.get(record.category, [])
            )
            if str(g).strip()
        ]
        has_stored_scope_key = "scope_ids" in target_dict
        stored_scopes = [
            str(s).strip()
            for s in (target_dict.get("scope_ids") if has_stored_scope_key else (record.question_ids or []))
            if str(s).strip() and str(s).strip() != "*"
        ]

        resolved_grants: list[str] = []
        resolved_scopes: list[str] = []
        bound_scope_digests: dict[str, str] = dict(target_dict.get("scope_data_sha256") or {})
        holdout_reply_approved = False
        if record.category == DecisionCategory.DECISION_F.value:
            _ho_disp, holdout_reply_approved = classify_pi_reply_disposition(
                normalized_reply,
                chosen_option=chosen_option,
                category=cat_val,
                explicit_approved=explicit_approved,
                unlock_holdout=True,
            )
            if unlock_holdout and is_approved and not holdout_reply_approved:
                raise PIDecisionValidationError(
                    f"Decision F reply for {decision_id} withholds or contradicts holdout opening while unlock_holdout=True (NEW D-R4-P0-01)."
                )
        if is_approved:
            allowed_grants = set(stored_req_grants)
            if authorizes is not None:
                caller_grants = [str(g).strip() for g in authorizes if str(g).strip() and str(g).strip() != "*"]
                if record.category == DecisionCategory.DECISION_F.value and "HOLDOUT_OPEN" in caller_grants:
                    if not unlock_holdout or not holdout_reply_approved:
                        raise PIDecisionValidationError(
                            f"Contradictory Decision F settlement on {decision_id}: 'HOLDOUT_OPEN' cannot be granted when "
                            "unlock_holdout is False or holdout-specific PI reply authorization is absent (NEW D-R4-P0-01)."
                        )
                if record.category == DecisionCategory.DECISION_G.value or allowed_grants:
                    unexpected_grants = [g for g in caller_grants if g not in allowed_grants]
                    if unexpected_grants:
                        raise PIDecisionValidationError(
                            f"Caller-supplied authorizes {unexpected_grants} exceed pending decision {decision_id} "
                            f"requested_grants {stored_req_grants}; raise a new decision for expanded authority (D-P0-12)."
                        )
                resolved_grants = [g for g in caller_grants if (not allowed_grants or g in allowed_grants)]
            else:
                resolved_grants = list(stored_req_grants)
                if record.category == DecisionCategory.DECISION_F.value:
                    if unlock_holdout and holdout_reply_approved and "HOLDOUT_OPEN" in allowed_grants:
                        if "HOLDOUT_OPEN" not in resolved_grants:
                            resolved_grants.append("HOLDOUT_OPEN")
                    else:
                        # Remove HOLDOUT_OPEN whenever unlock_holdout is False or holdout reply is not affirmatively approved (NEW D-R4-P0-01)!
                        resolved_grants = [g for g in resolved_grants if g != "HOLDOUT_OPEN"]
            if record.category == DecisionCategory.DECISION_F.value and (not unlock_holdout or not holdout_reply_approved):
                resolved_grants = [g for g in resolved_grants if g != "HOLDOUT_OPEN"]

            if scope_ids is not None:
                caller_scopes = [str(s).strip() for s in scope_ids if str(s).strip() and str(s).strip() != "*"]
                allowed_scopes = set(stored_scopes)
                if (record.category == DecisionCategory.DECISION_G.value or allowed_scopes) and not caller_scopes:
                    raise PIDecisionValidationError(
                        f"Approved scoped decision {decision_id} cannot use an empty scope_ids list; "
                        f"specify at least one authorized target from {stored_scopes} (D-P0-12)."
                    )
                if record.category == DecisionCategory.DECISION_G.value or allowed_scopes:
                    unexpected_scopes = [s for s in caller_scopes if s not in allowed_scopes]
                    if unexpected_scopes:
                        raise PIDecisionValidationError(
                            f"Caller-supplied scope_ids {unexpected_scopes} exceed pending decision {decision_id} "
                            f"requested scope_ids {stored_scopes}; raise a new decision for expanded target scope (D-P0-12)."
                        )
                resolved_scopes = [s for s in caller_scopes if (not allowed_scopes or s in allowed_scopes)]
            else:
                resolved_scopes = list(stored_scopes)
                if record.category == DecisionCategory.DECISION_G.value and "FIGURE_EXPORT" in resolved_grants and not resolved_scopes:
                    raise PIDecisionValidationError(
                        f"Decision G {decision_id} granting FIGURE_EXPORT requires explicit non-empty scope_ids (D-P0-12)."
                    )

            if record.category == DecisionCategory.DECISION_G.value or "FIGURE_EXPORT" in resolved_grants:
                live_digests = self._compute_figure_scope_digests(resolved_scopes)
                for sk, old_sha in bound_scope_digests.items():
                    if sk in live_digests and live_digests[sk] != old_sha:
                        raise PIDecisionValidationError(
                            f"Figure data.csv for '{sk}' changed after Decision G brief '{decision_id}' was issued; "
                            "raise a fresh Decision G for the modified figure (D-P0-15)."
                        )
                if "FIGURE_EXPORT" in resolved_grants:
                    unbound_new = sorted(sk for sk in live_digests if sk not in bound_scope_digests)
                    if unbound_new:
                        raise PIDecisionValidationError(
                            f"Figure data for {unbound_new} did not exist when Decision G brief '{decision_id}' was issued; "
                            "the PI never reviewed these bytes. Raise a fresh Decision G after the figure is final (D-P0-15)."
                        )
                bound_scope_digests.update(live_digests)

        remaining_pending = [
            d
            for d in pending_list
            if isinstance(d, dict)
            and str(d.get("decision_id")) != decision_id
            and d.get("status", "PENDING") == "PENDING"
        ]
        state["pending_pi_decisions"] = remaining_pending

        settled_ids = {
            str(d.get("decision_id"))
            for d in self.ledgers.read_all("decisions")
            if d.get("status") == "SETTLED" and d.get("decision_id")
        } | {decision_id}

        effective_deselected = set(deselect_question_ids or set())
        if not is_approved and record.question_ids and record.category in {
            DecisionCategory.DECISION_E.value,
            DecisionCategory.DECISION_F.value,
        }:
            effective_deselected |= set(record.question_ids)

        prior_completed = set(str(t) for t in state.get("completed_tasks", []))
        if scheduler is not None:
            scheduler.resolve_pi_decision(
                decision_id,
                deselect_question_ids=effective_deselected if effective_deselected else None,
                settled_decisions=settled_ids,
                state=state,
            )
            # Never record unrun deselected/deferred tasks in completed_tasks (R2-P1-12)
            newly_marked = [str(t) for t in state.get("completed_tasks", []) if str(t) not in prior_completed]
            if newly_marked:
                state["completed_tasks"] = [t for t in state.get("completed_tasks", []) if str(t) in prior_completed]
                desel_log = state.setdefault("execution_disclosure", {}).setdefault("deselected_unrun_tasks", [])
                for t_unrun in newly_marked:
                    if t_unrun not in desel_log:
                        desel_log.append(t_unrun)
        else:
            still_blocked: list[dict[str, Any]] = []
            unblocked_tids: list[str] = []
            desel_log = state.setdefault("execution_disclosure", {}).setdefault("deselected_unrun_tasks", [])
            for blk in state.get("blocked_tasks", []):
                if not isinstance(blk, dict):
                    continue
                if blk.get("reason") == "BLOCKED_ON_PI" and str(blk.get("decision_id")) == decision_id:
                    tid = str(blk.get("task_id", ""))
                    qid = str(blk.get("question_id") or "")
                    if (qid and qid in effective_deselected) or not is_approved:
                        # Record unrun task as deselected/deferred WITHOUT adding to completed_tasks (R2-P1-12)
                        if tid and tid not in desel_log:
                            desel_log.append(tid)
                    elif tid:
                        unblocked_tids.append(tid)
                else:
                    still_blocked.append(blk)
            state["blocked_tasks"] = still_blocked
            pend_tasks = list(state.get("pending_tasks", []))
            for tid in unblocked_tids:
                if tid not in pend_tasks and tid not in prior_completed:
                    pend_tasks.append(tid)
            state["pending_tasks"] = pend_tasks

        if is_approved and record.category == DecisionCategory.DECISION_D.value and "BUDGET_EXPAND" in resolved_grants:
            self._apply_approved_budget_expansion(state)

        if is_approved and selected_question_ids is not None:
            sel_set = {str(q).strip() for q in selected_question_ids if str(q).strip()}
            for q in state.get("candidate_questions", []):
                if not isinstance(q, dict):
                    continue
                qid = str(q.get("question_id", ""))
                if qid in sel_set:
                    q["pi_selected_for_design"] = True
                    q["branch_status"] = "PI_SELECTED"
                elif deselect_question_ids and qid in deselect_question_ids:
                    q["pi_selected_for_design"] = False
                    q["branch_status"] = "NOT_SELECTED"

        effective_unlock_holdout = bool(
            record.category == DecisionCategory.DECISION_F.value
            and is_approved
            and unlock_holdout
            and holdout_reply_approved
            and "HOLDOUT_OPEN" in resolved_grants
        )
        if record.category == DecisionCategory.DECISION_F.value and ("HOLDOUT_OPEN" in resolved_grants) != effective_unlock_holdout:
            raise PIDecisionValidationError(
                f"Contradictory Decision F grant/flag state on {decision_id}: HOLDOUT_OPEN vs unlock_holdout mismatch (NEW D-R4-P0-01)."
            )

        rev = int((state.get("execution_disclosure") or {}).get("state_revision", 0))
        settled_payload = record.to_dict()
        # NEW D-R5-P0-01: Never let original Decision F question_ids expand a narrowed approved scope_ids in ledgers.py!
        settled_qids = (
            [q for q in record.question_ids if q in set(resolved_scopes)]
            if (record.category == DecisionCategory.DECISION_F.value and is_approved and scope_ids is not None)
            else list(record.question_ids)
        )
        settled_payload.update(
            {
                "question_ids": settled_qids,
                "requested_question_ids": list(record.question_ids),
                "project_id": str(target_dict.get("project_id") or state.get("project_id") or ""),
                "disposition": disposition,
                "approved": is_approved,
                "requested_grants": stored_req_grants,
                "requested_scope_ids": stored_scopes,
                "authorizes": resolved_grants,
                "scope_ids": resolved_scopes,
                "unlock_holdout": effective_unlock_holdout,
                "allow_gate_override": bool(allow_gate_override and is_approved),
                "error_source_independent_attested": bool(error_source_independent_attested and is_approved),
                "registered_holdout_scripts": dict(registered_holdout_scripts or {}) if (is_approved and effective_unlock_holdout) else (dict(registered_holdout_scripts or {}) if is_approved else {}),
                "registered_holdout_specs": dict(registered_holdout_specs or {}) if is_approved else {},
                "scope_data_sha256": bound_scope_digests if is_approved else {},
                "figure_data_sha256": (
                    next(iter(set(bound_scope_digests.values())))
                    if (is_approved and len(set(bound_scope_digests.values())) == 1)
                    else ""
                ),
                "multiplicity_rule": str(multiplicity_rule or "holm_bonferroni_familywise"),
            }
        )
        self.ledgers.append_decision(settled_payload, state_revision=rev)
        self._append_decision_history_markdown(record, disposition=disposition, authorizes=resolved_grants)
        self._write_consolidated_pending_file(remaining_pending, state=state)

        has_running = bool(state.get("running_tasks"))
        has_runnable = self._has_runnable_ready_tasks(state, scheduler)
        if remaining_pending and not has_running and not has_runnable:
            state["project_status"] = ProjectStatus.WAITING_FOR_PI.value
        elif state.get("project_status") == ProjectStatus.WAITING_FOR_PI.value and (not remaining_pending or has_runnable):
            state["project_status"] = (
                (next_status_if_unblocked if is_approved else None)
                or ProjectStatus.SCIENTIFIC_DISCUSSION.value
            )

        confirmation_echo = (
            f"Recorded PI reply for {decision_id} ({record.category}, disposition={disposition}) "
            f"via {src_val} at {record.settled_utc}: chosen='{record.chosen_option}'."
        )
        state["next_actions"] = [confirmation_echo]
        self.state_store.save(state)
        return {
            "decision_record": settled_payload,
            "status": "SETTLED",
            "disposition": disposition,
            "approved": is_approved,
            "confirmation_echo": confirmation_echo,
            "remaining_pending_count": len(remaining_pending),
        }

    def select_questions_for_phase9(
        self,
        state: dict[str, Any],
        *,
        question_ids: list[str],
        reply_text: str,
        reply_source: str | ReplySource = ReplySource.DIRECT_TERMINAL,
        unlock_holdout: bool = False,
        scheduler: DAGScheduler | None = None,
        allow_gate_override: bool = False,
        explicit_approved: bool | None = None,
        error_source_independent_attested: bool = False,
        registered_holdout_scripts: dict[str, str] | None = None,
        multiplicity_rule: str = "holm_bonferroni_familywise",
    ) -> dict[str, Any]:
        """Settle or create+settle Decision F when PI selects question(s) for Phase 9 research design."""
        clean_qids: list[str] = []
        for q in question_ids:
            sq = str(q).strip()
            if sq and sq not in clean_qids:
                clean_qids.append(sq)
        if not clean_qids:
            raise PIDecisionValidationError("At least one question_id is required for Phase 9 selection.")

        known_qs = {
            str(q.get("question_id")): q
            for q in state.get("candidate_questions", [])
            if isinstance(q, dict) and q.get("question_id")
        }
        unknown = [qid for qid in clean_qids if qid not in known_qs]
        if unknown:
            raise PIDecisionValidationError(f"Unknown candidate question_id(s): {unknown}")

        if not allow_gate_override:
            failed_selected: list[str] = []
            for qid in clean_qids:
                q_obj = known_qs[qid]
                verdict_u = str(q_obj.get("verdict") or "").strip().upper()
                pilot_u = str(q_obj.get("pilot_screening_status") or "").strip().upper()
                gates = q_obj.get("gates_g1_g4") if isinstance(q_obj.get("gates_g1_g4"), dict) else {}
                has_gate_fail = any(
                    str(gv).strip().upper() in {"FAIL", "FAIL_FATAL", "FATAL"}
                    for gv in gates.values()
                )
                if verdict_u == CandidateVerdict.STOP.value or pilot_u == "FALSIFIED" or has_gate_fail:
                    failed_selected.append(qid)
            if failed_selected:
                raise PIDecisionValidationError(
                    f"Cannot select hard-gate failed or STOP/FALSIFIED question(s) {failed_selected} for Phase 9 "
                    "without explicit allow_gate_override=True."
                )

        # Evaluate disposition up front so ambiguous replies fail closed before mutating state
        disposition, is_approved = classify_pi_reply_disposition(
            reply_text,
            category=DecisionCategory.DECISION_F,
            explicit_approved=explicit_approved,
            unlock_holdout=bool(unlock_holdout),
        )
        if disposition == "UNCLEAR":
            raise PIDecisionValidationError(
                "Ambiguous PI reply for Phase 9 selection (Decision F); state explicit approval (e.g. Approve/Yes) or refusal (Reject/Hold)."
            )

        all_qids = set(known_qs.keys())
        f_grants = ["DESIGN_FREEZE"] + (["HOLDOUT_OPEN"] if unlock_holdout else []) + (
            ["INDEPENDENT_DATA_CONFIRM"] if error_source_independent_attested else []
        )

        # Identify pending Decision B choice sets; NEVER auto-settle unscoped or unrelated Decision B records (D-P1-13)!
        matching_pending_b: list[dict[str, Any]] = []
        unrelated_pending_b_qids: set[str] = set()
        for d_item in state.get("pending_pi_decisions", []):
            if not (
                isinstance(d_item, dict)
                and d_item.get("category") == DecisionCategory.DECISION_B.value
                and d_item.get("status", "PENDING") == "PENDING"
            ):
                continue
            b_qset = {str(x).strip() for x in (d_item.get("scope_ids") or d_item.get("question_ids") or []) if str(x).strip()}
            # D-P1-13: only structured selectable question IDs count; never infer choices from option label text
            if b_qset and set(clean_qids).issubset(b_qset):
                matching_pending_b.append(d_item)
            else:
                unrelated_pending_b_qids |= b_qset

        deselected = (all_qids - set(clean_qids)) - unrelated_pending_b_qids

        pending_f = next(
            (
                d
                for d in state.get("pending_pi_decisions", [])
                if isinstance(d, dict)
                and d.get("category") == DecisionCategory.DECISION_F.value
                and d.get("status", "PENDING") == "PENDING"
                and set(str(x) for x in (d.get("question_ids") or [])) == set(clean_qids)
                and set(f_grants).issubset(
                    set(str(g) for g in (d.get("requested_grants") or DEFAULT_CATEGORY_GRANTS[DecisionCategory.DECISION_F.value]))
                )
            ),
            None,
        )
        if pending_f is None:
            opts = [
                {
                    "option_id": f"Select_{'_'.join(clean_qids)}",
                    "label": f"推进 {', '.join(clean_qids)} 进入 Phase 9 正式研究设计",
                    "description": (
                        f"冻结 {', '.join(clean_qids)} 的 24 节正式研究方案"
                        + (" 并锁定对应预注册预留验证集协议。" if unlock_holdout else "（暂不开启预留验证集）。")
                    ),
                    "cost_or_risk": "一次性确认性边界约束" if unlock_holdout else "可逆文本方案生成",
                },
                {
                    "option_id": "Option_HOLD",
                    "label": "暂缓进入 Phase 9（HOLD）",
                    "description": "保持候选问题在探索/待补充状态，不冻结正式研究方案。",
                    "cost_or_risk": "零额外消耗",
                },
            ]
            rec_created, _ = self.raise_decision(
                state,
                category=DecisionCategory.DECISION_F,
                summary=f"确认是否将候选问题 {', '.join(clean_qids)} 推进至 Phase 9 正式研究设计。",
                questions_for_pi=[
                    f"是否确认选择 {', '.join(clean_qids)} 生成冻结版 RESEARCH_DESIGN_v01.md？",
                    "是否授权在预注册脚本与规格哈希锁定后按一次性规则使用预留验证集（holdout）？",
                ],
                options=opts,
                question_ids=clean_qids,
                requested_grants=f_grants,
                scope_ids=clean_qids,
                scheduler=scheduler,
                findings_text=(
                    "已完成前序阶段筛查与独立否证审计，候选问题硬门槛状态："
                    + "; ".join(
                        f"{qid} (verdict={known_qs[qid].get('verdict', CandidateVerdict.HOLD.value)}, origin={known_qs[qid].get('origin', 'POST-DATA')})"
                        for qid in clean_qids
                    )
                ),
            )
            dec_id = rec_created.decision_id
        else:
            dec_id = str(pending_f["decision_id"])

        snap_scripts, snap_specs = self._snapshot_preregistered_holdout_plans(
            clean_qids,
            project_id=str(state.get("project_id") or ""),
        )
        if registered_holdout_scripts:
            for k, v in registered_holdout_scripts.items():
                if str(k).strip() and str(v).strip():
                    snap_scripts[str(k).strip()] = str(v).strip()

        chosen = (
            f"SELECT:{','.join(clean_qids)}|UNLOCK_HOLDOUT:{bool(unlock_holdout)}"
            if is_approved
            else "Option_HOLD"
        )

        res = self.record_decision_reply(
            state,
            decision_id=dec_id,
            reply_text=reply_text,
            chosen_option=chosen,
            reply_source=reply_source,
            selected_question_ids=(clean_qids if is_approved else None),
            deselect_question_ids=(deselected if is_approved else None),
            scheduler=scheduler,
            next_status_if_unblocked=(ProjectStatus.RESEARCH_DESIGN.value if is_approved else None),
            explicit_approved=is_approved,
            authorizes=(f_grants if is_approved else []),
            scope_ids=(clean_qids if is_approved else []),
            unlock_holdout=bool(unlock_holdout and is_approved),
            registered_holdout_scripts=snap_scripts,
            registered_holdout_specs=snap_specs,
            multiplicity_rule=multiplicity_rule,
            allow_gate_override=allow_gate_override,
            error_source_independent_attested=error_source_independent_attested,
        )
        if not is_approved:
            self.state_store.save(state)
            raise PIDecisionValidationError(
                f"PI declined Phase 9 selection for {clean_qids} (disposition={disposition}); design freeze and holdout remain locked."
            )
        # NEW D-R3-P1-01: advance ONLY when the authoritative Decision F settlement is approved & settled with DESIGN_FREEZE
        settled_rec = res.get("decision_record") if isinstance(res.get("decision_record"), dict) else {}
        if (
            res.get("approved") is not True
            or str(res.get("status") or "").upper() != "SETTLED"
            or str(settled_rec.get("status") or "").upper() != "SETTLED"
            or "DESIGN_FREEZE" not in (settled_rec.get("authorizes") or [])
        ):
            self.state_store.save(state)
            raise PIDecisionValidationError(
                f"Decision F settlement for {clean_qids} was not approved (disposition={res.get('disposition')}); "
                "Phase 9 not advanced and dependent Decision B choices left pending."
            )

        for open_b in matching_pending_b:
            if str(open_b.get("decision_id")) == dec_id:
                continue
            b_scopes = [
                str(x).strip()
                for x in (open_b.get("scope_ids") or open_b.get("question_ids") or [])
                if str(x).strip()
            ]
            b_selected_scope = [q for q in clean_qids if (not b_scopes or q in set(b_scopes))]
            b_desel = (set(b_scopes) - set(b_selected_scope)) if b_scopes else deselected
            self.record_decision_reply(
                state,
                decision_id=str(open_b["decision_id"]),
                reply_text=reply_text,
                chosen_option=chosen,
                reply_source=reply_source,
                selected_question_ids=b_selected_scope,
                deselect_question_ids=b_desel,
                scheduler=scheduler,
                next_status_if_unblocked=ProjectStatus.RESEARCH_DESIGN.value,
                explicit_approved=True,
                authorizes=["PATH_SELECTED"],
                scope_ids=b_selected_scope,
            )

        state["current_phase"] = "PHASE_9_HANDOFF"
        remaining_pend = [
            d for d in state.get("pending_pi_decisions", [])
            if isinstance(d, dict) and d.get("status", "PENDING") == "PENDING"
        ]
        if remaining_pend and not state.get("running_tasks") and not self._has_runnable_ready_tasks(state, scheduler):
            state["project_status"] = ProjectStatus.WAITING_FOR_PI.value
        else:
            state["project_status"] = ProjectStatus.RESEARCH_DESIGN.value
        self.state_store.save(state)
        return res

    def _append_decision_history_markdown(
        self,
        record: PIDecisionRecord,
        *,
        disposition: str = "APPROVED",
        authorizes: list[str] | None = None,
    ) -> None:
        self.pi_dir.mkdir(parents=True, exist_ok=True)
        header = "# PI 科学决策历史档案 (`DECISION_HISTORY.md`)\n\n"
        existing = self.history_path.read_text(encoding="utf-8") if self.history_path.is_file() else header
        if not existing.startswith("# "):
            existing = header + existing
        grants_str = ", ".join(authorizes or []) if authorizes else "NONE"
        raw_verbatim = str(record.pi_reply_verbatim or "")
        quoted_lines = "\n".join(f"> {ln}" for ln in (raw_verbatim.splitlines() or [""]))
        entry = (
            f"## `{record.decision_id}` — `{record.category}` (`{record.settled_utc}`)\n"
            f"- **关联问题**：`{', '.join(record.question_ids) or 'GLOBAL'}`\n"
            f"- **触发摘要**：{record.summary}\n"
            f"- **裁决状态（Disposition）**：`{disposition}` | **授权范围**：`{grants_str}`\n"
            f"- **回复来源（Provenance）**：`{record.reply_source}`\n"
            f"- **选定方案**：`{record.chosen_option}`\n"
            f"- **PI 原始回复全文**：\n\n"
            f"{quoted_lines}\n\n"
        )
        atomic_write_bytes(self.history_path, (existing.rstrip() + "\n\n" + entry).encode("utf-8"))

    def submit_control_inbox_reply(
        self,
        *,
        decision_id: str,
        reply_text: str,
        chosen_option: str | None = None,
        reply_source: str = ReplySource.DIRECT_TERMINAL.value,
        explicit_approved: bool | None = None,
    ) -> Path:
        """Queue a validated PI reply in _internal/control/ when an active coordinator holds CoordinatorLock (D21, D-P2-03)."""
        clean_id = str(decision_id or "").strip()
        if not clean_id:
            raise PIDecisionValidationError("decision_id cannot be empty.")
        raw_reply = "" if reply_text is None else str(reply_text)
        if not raw_reply.strip():
            raise PIDecisionValidationError("PI reply cannot be empty.")
        valid_sources = {s.value for s in ReplySource}
        if reply_source not in valid_sources:
            raise PIDecisionValidationError(
                f"Invalid reply_source '{reply_source}'. Must be one of {sorted(valid_sources)}."
            )
        leaks = scan_text_for_privacy_leaks(raw_reply)
        if leaks:
            raise PIDecisionValidationError(f"Privacy leak detected in PI reply text: {leaks[0]}")
        payload: dict[str, Any] = {
            "decision_id": clean_id,
            "reply_text": raw_reply,
            "chosen_option": chosen_option,
            "reply_source": reply_source,
        }
        if explicit_approved is not None:
            payload["explicit_approved"] = bool(explicit_approved)
        return submit_control_command(self.workspace_root, "decide", payload)
