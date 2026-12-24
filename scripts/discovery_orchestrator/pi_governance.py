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
    r"(?:\b(?:no|nope|not|never|don't|do\s+not|cannot|can't|won't|reject(?:ed)?|refuse(?:d)?|"
    r"deny|denied|hold|stop|cancel(?:led)?|wait|defer(?:red)?|postpone|delay|unapproved|unauthorized|"
    r"keep\s+(?:the\s+)?(?:cap|limit|baseline)|proceed[_\s]+falsify)\b|"
    r"不批准|不同意|不授权|不开启|不冻结|不导出|不执行|不扩充|不要|不可|不能|暂不|暂缓|拒绝|维持|等待|延后|终止|"
    r"^\s*否(?:[，,。\s]|$))",
    re.IGNORECASE,
)
_AUTH_POSITIVE_APPROVAL_RE = re.compile(
    r"(?:\b(?:yes|approve|approved|confirm|confirmed|proceed|select|selected|accept|accepted|"
    r"authorize|authorized|allow|allowed|grant|granted|expand|extend)\b|"
    r"同意|批准|确认|通过|允许|授权|开启|冻结|扩充)",
    re.IGNORECASE,
)
_SECONDARY_PRIMARY_NEGATION_RE = re.compile(
    r"(?:\b(?:do\s+not|don't|not|never)\s+(?:approve|authorize|freeze|proceed|export|expand|extend|select)\b|"
    r"不批准|不授权|不冻结|不导出|不扩充|暂缓进入)",
    re.IGNORECASE,
)


def classify_pi_reply_disposition(
    reply_text: str,
    chosen_option: str | None = None,
    *,
    category: str | DecisionCategory | None = None,
    explicit_approved: bool | None = None,
) -> tuple[str, bool]:
    """Classify a PI reply into structured disposition + approval boolean (R2-P0-2, R2-P1-12).

    - Informational/choice categories (Decision A/B/C): substantive replies like
      'No, litter was only removed in 2022' return ('ANSWERED', True); explicit HOLD/DEFER
      returns ('DEFERRED', False).
    - Authorization gates (Decision D/E/F/G): fail CLOSED! Any negation/refusal/wait/keep-cap
      returns ('REJECTED', False); clear positive approval returns ('APPROVED', True);
      unrecognized/ambiguous text returns ('UNCLEAR', False) and never auto-approves.
    """
    cat_val = category.value if isinstance(category, DecisionCategory) else str(category or "").strip()
    is_informational = cat_val in INFORMATIONAL_DECISION_CATEGORIES

    if explicit_approved is not None:
        if is_informational:
            return ("ANSWERED", True) if explicit_approved else ("DEFERRED", False)
        return ("APPROVED", True) if explicit_approved else ("REJECTED", False)

    opt_str = str(chosen_option or "").strip()
    text = str(reply_text or "").strip()
    if not text:
        return ("DEFERRED", False) if is_informational else ("REJECTED", False)

    if is_informational:
        if opt_str and _REFUSAL_OPTION_RE.search(opt_str):
            return ("DEFERRED", False)
        if _BARE_INFO_DEFER_RE.match(text):
            return ("DEFERRED", False)
        return ("ANSWERED", True)

    # Authorization gate (Decision D, E, F, G, or unspecified gate): fail closed!
    if opt_str and not opt_str.upper().startswith("SELECT:"):
        if _REFUSAL_OPTION_RE.search(opt_str):
            return ("REJECTED", False)

    primary_clause = text.split(";", 1)[0].strip()
    secondary_clause = text.split(";", 1)[1].strip() if ";" in text else ""

    if _AUTH_NEGATION_OR_REFUSAL_RE.search(primary_clause):
        return ("REJECTED", False)
    if secondary_clause and _SECONDARY_PRIMARY_NEGATION_RE.search(secondary_clause):
        return ("REJECTED", False)

    has_positive_opt = bool(opt_str and not opt_str.upper().startswith("SELECT:") and _APPROVAL_OPTION_RE.search(opt_str))
    if _AUTH_POSITIVE_APPROVAL_RE.search(primary_clause) or has_positive_opt:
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

    positions: list[int] = []
    for heading in REQUIRED_BRIEF_SECTIONS_8:
        idx = markdown_text.find(heading)
        if idx < 0:
            raise PIDecisionValidationError(f"PI brief missing required section heading: '{heading}'.")
        positions.append(idx)

    if positions != sorted(positions):
        raise PIDecisionValidationError("PI brief sections 一 through 八 must appear in exact sequential order.")

    sec7_start = positions[6] + len(REQUIRED_BRIEF_SECTIONS_8[6])
    sec8_start = positions[7]
    sec7_body = markdown_text[sec7_start:sec8_start].strip()
    numbered_qs = [
        line.strip()
        for line in sec7_body.splitlines()
        if re.match(r"^(?:\d+[\.\)、]|[-*]\s*Q\d+)", line.strip())
    ]
    if not (1 <= len(numbered_qs) <= 3):
        raise PIDecisionValidationError(
            f"Section 七 must contain between 1 and 3 concrete questions for the PI; found {len(numbered_qs)}."
        )

    sec4_start = positions[3] + len(REQUIRED_BRIEF_SECTIONS_8[3])
    sec5_start = positions[4]
    sec4_body = markdown_text[sec4_start:sec5_start]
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
            outputs_cnt = int(meta.get("outputs", 0))
            if not is_avail and outputs_cnt == 0:
                agent_lines = [
                    ln for ln in sec4_body.splitlines() if display.lower() in ln.lower()
                ]
                if not agent_lines:
                    raise PIDecisionValidationError(
                        f"INV-04 violation: unavailable agent '{agent_key}' must be explicitly marked absent in Section 四."
                    )
                for ln in agent_lines:
                    rhs = ln.split(":", 1)[1] if ":" in ln else (ln.split("：", 1)[1] if "：" in ln else ln)
                    if not any(marker in rhs for marker in absence_markers):
                        raise PIDecisionValidationError(
                            f"INV-04 violation: line mentioning absent agent '{agent_key}' lacks absence marker in Section 四."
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
    def check_authorization(
        ledgers: LedgerStore,
        *,
        category: str | DecisionCategory,
        required_grant: str | None = None,
        target_id: str | None = None,
    ) -> dict[str, Any] | None:
        """Return the latest matching settled PI decision ONLY if approved and granting required_grant (R2-P0-2)."""
        cat_val = category.value if isinstance(category, DecisionCategory) else str(category).strip()
        for dec in reversed(ledgers.read_all("decisions")):
            if dec.get("category") != cat_val or dec.get("status") != "SETTLED":
                continue

            q_ids = [str(x).strip() for x in (dec.get("question_ids") or []) if str(x).strip()]
            scope_ids = [str(x).strip() for x in (dec.get("scope_ids") or []) if str(x).strip()]
            req_grants_on_rec = [str(x).strip() for x in (dec.get("requested_grants") or []) if str(x).strip()]
            grants_on_rec = dec.get("authorizes") if isinstance(dec.get("authorizes"), list) else None

            # For Decision G, filter by requested/authorized grant AND exact target_id (never '*' wildcard!)
            if cat_val == DecisionCategory.DECISION_G.value:
                if required_grant is not None:
                    relevant_grant = (
                        (grants_on_rec is not None and required_grant in grants_on_rec)
                        or (required_grant in req_grants_on_rec)
                    )
                    if not relevant_grant:
                        continue
                if target_id is not None:
                    declared_targets = set(scope_ids or q_ids)
                    if target_id not in declared_targets:
                        continue
            else:
                if target_id is not None:
                    declared_targets = set(scope_ids or q_ids)
                    if declared_targets and target_id not in declared_targets:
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
    ) -> str:
        """Render Section 四 strictly from real runtime agent availability and logged records (INV-04, B-P1-8)."""
        avail_map = state.get("available_agents") or {}
        opinions = agent_opinions or {}
        sessions = state.get("agent_sessions") if isinstance(state.get("agent_sessions"), list) else []
        session_ref_by_agent: dict[str, str] = {}
        valid_session_refs: set[str] = set()
        for sess in sessions:
            if isinstance(sess, dict) and sess.get("status") == "COMPLETED":
                ag_name = str(sess.get("agent_name") or sess.get("agent") or "").strip().lower()
                sid = str(sess.get("task_id") or sess.get("session_id") or "").strip()
                if ag_name and sid:
                    session_ref_by_agent[ag_name] = sid
                    valid_session_refs.add(sid)
        fp_props = ((state.get("frozen_proposals") or {}).get("proposals") or {})
        for ag_k, fp_meta in fp_props.items():
            if isinstance(fp_meta, dict) and fp_meta.get("frozen_relpath"):
                valid_session_refs.add(str(fp_meta["frozen_relpath"]))

        lines: list[str] = []

        for key, label in (("gemini", "Gemini"), ("claude", "Claude"), ("codex", "Codex")):
            meta = avail_map.get(key) if isinstance(avail_map.get(key), dict) else {}
            avail = str(meta.get("availability") or Availability.NOT_AUTHORIZED.value)
            transport = str(meta.get("transport") or "none")
            model_id = str(meta.get("verified_model") or meta.get("model") or "unspecified")
            outputs_cnt = int(meta.get("outputs", 0))
            has_real_output = (outputs_cnt > 0) or (key in session_ref_by_agent)

            op_entry = opinions.get(key)
            if avail != Availability.AVAILABLE.value and not has_real_output:
                lines.append(
                    f"- **{label}** (`{avail}`): 未参与（当前真实状态 `{avail}`，无模型输出记录，绝不代拟意见）。"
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
                if valid_session_refs and raw_src and raw_src not in valid_session_refs:
                    src = session_ref_by_agent.get(key) or f"outputs={outputs_cnt}"
                else:
                    src = raw_src or session_ref_by_agent.get(key) or f"outputs={outputs_cnt}"
                if not pos:
                    lines.append(f"- **{label}** (`{avail}`): 未参与（无已记录立场）。")
                else:
                    lines.append(f"- **{label}** (`{transport}` / `{model_id}` | 来源 `{src}`): {pos}")
            else:
                src_hint = session_ref_by_agent.get(key) or f"outputs={outputs_cnt}"
                lines.append(f"- **{label}** (`{transport}` / `{model_id}` | 来源 `{src_hint}`): {str(op_entry).strip()}")

        return "\n".join(lines)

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
    ) -> str:
        """Build a validated 8-section Chinese/bilingual PI decision brief."""
        q_scope = ", ".join(record.question_ids) if record.question_ids else "GLOBAL"
        blocked_str = ", ".join(record.blocked_tasks) if record.blocked_tasks else "无（仅阻塞当前确认动作）"
        continuing_str = (
            ", ".join(record.continuing_tasks)
            if record.continuing_tasks
            else "无其他待运行并行任务（当前队列已排空，等待 PI 回复）"
        )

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

        sec4 = self.format_agent_opinions_section(state, agent_opinions)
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
        validate_pi_brief(md, available_agents=state.get("available_agents"))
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

        clean_req_grants = [str(g).strip() for g in (requested_grants or DEFAULT_CATEGORY_GRANTS.get(cat_val, [])) if str(g).strip()]
        clean_scope_ids = [
            str(s).strip()
            for s in (scope_ids if scope_ids is not None else (question_ids or []))
            if str(s).strip() and str(s).strip() != "*"
        ]

        pending_dict = record.to_dict()
        pending_dict["requested_grants"] = clean_req_grants
        pending_dict["scope_ids"] = clean_scope_ids

        pending_list = [
            d for d in state.get("pending_pi_decisions", [])
            if isinstance(d, dict) and d.get("status", "PENDING") == "PENDING"
        ]
        pending_list.append(pending_dict)
        state["pending_pi_decisions"] = pending_list

        self._write_consolidated_pending_file(pending_list)

        rev = int((state.get("execution_disclosure") or {}).get("state_revision", 0))
        self.ledgers.append_decision(pending_dict, state_revision=rev)

        has_running = bool(state.get("running_tasks"))
        has_runnable = False
        if scheduler is not None:
            wait_st = scheduler.compute_project_wait_state()
            has_runnable = wait_st is None
        else:
            has_runnable = bool(state.get("pending_tasks"))

        if not has_running and not has_runnable:
            state["project_status"] = ProjectStatus.WAITING_FOR_PI.value
            state["next_actions"] = [
                f"Review 07_PI_DECISIONS/PENDING_DECISIONS.md and respond via 'decide --decision-id {decision_id} --reply ...'."
            ]

        self.state_store.save(state)
        return record, brief_md

    def _write_consolidated_pending_file(self, active_pending: list[dict[str, Any]]) -> None:
        self.pi_dir.mkdir(parents=True, exist_ok=True)
        if not active_pending:
            cleared = (
                "# 当前待决 PI 科学决策\n\n"
                "- 当前无待决 `Decision A–G` 事项（历史已裁决记录见 `DECISION_HISTORY.md`）。\n"
            )
            atomic_write_bytes(self.pending_brief_path, cleared.encode("utf-8"))
            return

        parts: list[str] = []
        for item in active_pending:
            did = str(item.get("decision_id", ""))
            indiv = self.pi_dir / f"{did}.md"
            if indiv.is_file():
                parts.append(indiv.read_text(encoding="utf-8").strip())
        consolidated = ("\n\n---\n\n".join(parts) + "\n") if parts else ""
        if consolidated:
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

    def _snapshot_preregistered_holdout_plans(
        self,
        question_ids: list[str],
    ) -> tuple[dict[str, str], dict[str, dict[str, Any]]]:
        """Snapshot pre-registered holdout scripts and spec hashes from tests.jsonl into Decision F (R2-P0-1)."""
        q_set = set(question_ids)
        scripts_map: dict[str, str] = {}
        specs_map: dict[str, dict[str, Any]] = {}
        for t in self.ledgers.read_all("tests"):
            if t.get("status") == "REGISTERED_PLAN" and t.get("partition") == "holdout":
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
        verbatim = str(reply_text or "").strip()
        if not verbatim:
            raise PIDecisionValidationError(
                "PI reply cannot be empty; silence or blank input never implies approval."
            )

        src_val = reply_source.value if isinstance(reply_source, ReplySource) else str(reply_source).strip()
        valid_sources = {s.value for s in ReplySource}
        if src_val not in valid_sources:
            raise PIDecisionValidationError(
                f"Invalid reply_source '{src_val}'. Must be one of {sorted(valid_sources)}."
            )

        leaks = scan_text_for_privacy_leaks(verbatim)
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
            verbatim,
            chosen_option=chosen_option,
            category=cat_val,
            explicit_approved=explicit_approved,
        )

        # Fail closed on ambiguous authorization replies: keep decision PENDING (R2-P0-2)
        if disposition == "UNCLEAR":
            raise PIDecisionValidationError(
                f"Ambiguous PI reply for authorization gate {decision_id} ({cat_val}); decision remains PENDING. "
                "State explicit approval (e.g., Approve/Yes) or refusal (Reject/Hold), or pass --approve / --reject."
            )

        record = PIDecisionRecord.from_dict(target_dict)
        record.status = "SETTLED"
        record.settled_utc = utc_now_iso()
        record.pi_reply_verbatim = verbatim
        record.chosen_option = chosen_option or verbatim[:120]
        record.reply_source = src_val

        stored_req_grants = [
            str(g).strip()
            for g in (target_dict.get("requested_grants") or DEFAULT_CATEGORY_GRANTS.get(record.category, []))
            if str(g).strip()
        ]
        stored_scopes = [
            str(s).strip()
            for s in (target_dict.get("scope_ids") or record.question_ids or [])
            if str(s).strip() and str(s).strip() != "*"
        ]

        resolved_grants: list[str] = []
        resolved_scopes: list[str] = []
        if is_approved:
            if authorizes is not None:
                resolved_grants = [str(g).strip() for g in authorizes if str(g).strip()]
            else:
                resolved_grants = list(stored_req_grants)
                if record.category == DecisionCategory.DECISION_F.value and unlock_holdout:
                    if "HOLDOUT_OPEN" not in resolved_grants:
                        resolved_grants.append("HOLDOUT_OPEN")
            raw_scopes = scope_ids if scope_ids is not None else stored_scopes
            resolved_scopes = [str(s).strip() for s in raw_scopes if str(s).strip() and str(s).strip() != "*"]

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

        rev = int((state.get("execution_disclosure") or {}).get("state_revision", 0))
        settled_payload = record.to_dict()
        settled_payload.update(
            {
                "disposition": disposition,
                "approved": is_approved,
                "requested_grants": stored_req_grants,
                "authorizes": resolved_grants,
                "scope_ids": resolved_scopes,
                "unlock_holdout": bool(unlock_holdout and is_approved),
                "allow_gate_override": bool(allow_gate_override and is_approved),
                "error_source_independent_attested": bool(error_source_independent_attested and is_approved),
                "registered_holdout_scripts": dict(registered_holdout_scripts or {}) if is_approved else {},
                "registered_holdout_specs": dict(registered_holdout_specs or {}) if is_approved else {},
                "multiplicity_rule": str(multiplicity_rule or "holm_bonferroni_familywise"),
            }
        )
        self.ledgers.append_decision(settled_payload, state_revision=rev)
        self._append_decision_history_markdown(record, disposition=disposition, authorizes=resolved_grants)
        self._write_consolidated_pending_file(remaining_pending)

        if remaining_pending and not state.get("pending_tasks") and not state.get("running_tasks"):
            state["project_status"] = ProjectStatus.WAITING_FOR_PI.value
        elif state.get("project_status") == ProjectStatus.WAITING_FOR_PI.value:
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
        )
        if disposition == "UNCLEAR":
            raise PIDecisionValidationError(
                "Ambiguous PI reply for Phase 9 selection (Decision F); state explicit approval (e.g. Approve/Yes) or refusal (Reject/Hold)."
            )

        all_qids = set(known_qs.keys())
        deselected = all_qids - set(clean_qids)
        f_grants = ["DESIGN_FREEZE"] + (["HOLDOUT_OPEN"] if unlock_holdout else []) + (
            ["INDEPENDENT_DATA_CONFIRM"] if error_source_independent_attested else []
        )

        pending_f = next(
            (
                d
                for d in state.get("pending_pi_decisions", [])
                if isinstance(d, dict)
                and d.get("category") == DecisionCategory.DECISION_F.value
                and d.get("status", "PENDING") == "PENDING"
                and set(str(x) for x in (d.get("question_ids") or [])) == set(clean_qids)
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

        snap_scripts, snap_specs = self._snapshot_preregistered_holdout_plans(clean_qids)
        if registered_holdout_scripts:
            for k, v in registered_holdout_scripts.items():
                if str(k).strip() and str(v).strip():
                    snap_scripts[str(k).strip()] = str(v).strip()

        chosen = (
            f"SELECT:{','.join(clean_qids)}|UNLOCK_HOLDOUT:{bool(unlock_holdout)}"
            if is_approved
            else "Option_HOLD"
        )

        if is_approved:
            for open_b in [
                d
                for d in list(state.get("pending_pi_decisions", []))
                if isinstance(d, dict)
                and d.get("category") == DecisionCategory.DECISION_B.value
                and d.get("status", "PENDING") == "PENDING"
                and str(d.get("decision_id")) != dec_id
            ]:
                self.record_decision_reply(
                    state,
                    decision_id=str(open_b["decision_id"]),
                    reply_text=reply_text,
                    chosen_option=chosen,
                    reply_source=reply_source,
                    selected_question_ids=clean_qids,
                    deselect_question_ids=deselected,
                    scheduler=scheduler,
                    next_status_if_unblocked=ProjectStatus.RESEARCH_DESIGN.value,
                    explicit_approved=True,
                    authorizes=["PATH_SELECTED"],
                    scope_ids=clean_qids,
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

        state["current_phase"] = "PHASE_9_HANDOFF"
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
        entry = (
            f"## `{record.decision_id}` — `{record.category}` (`{record.settled_utc}`)\n"
            f"- **关联问题**：`{', '.join(record.question_ids) or 'GLOBAL'}`\n"
            f"- **触发摘要**：{record.summary}\n"
            f"- **裁决状态（Disposition）**：`{disposition}` | **授权范围**：`{grants_str}`\n"
            f"- **回复来源（Provenance）**：`{record.reply_source}`\n"
            f"- **选定方案**：`{record.chosen_option}`\n"
            f"- **PI 原始回复全文**：\n\n"
            f"> {record.pi_reply_verbatim}\n\n"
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
        """Queue a validated PI reply in _internal/control/ when an active coordinator holds CoordinatorLock (D21)."""
        clean_id = str(decision_id or "").strip()
        if not clean_id:
            raise PIDecisionValidationError("decision_id cannot be empty.")
        clean_reply = str(reply_text or "").strip()
        if not clean_reply:
            raise PIDecisionValidationError("PI reply cannot be empty.")
        valid_sources = {s.value for s in ReplySource}
        if reply_source not in valid_sources:
            raise PIDecisionValidationError(
                f"Invalid reply_source '{reply_source}'. Must be one of {sorted(valid_sources)}."
            )
        leaks = scan_text_for_privacy_leaks(clean_reply)
        if leaks:
            raise PIDecisionValidationError(f"Privacy leak detected in PI reply text: {leaks[0]}")
        payload: dict[str, Any] = {
            "decision_id": clean_id,
            "reply_text": clean_reply,
            "chosen_option": chosen_option,
            "reply_source": reply_source,
        }
        if explicit_approved is not None:
            payload["explicit_approved"] = bool(explicit_approved)
        return submit_control_command(self.workspace_root, "decide", payload)
