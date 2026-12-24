# 【需要PI参与的科学决策】

> **Usage rule / 使用规则:** Write this brief as soon as a branch reaches `Decision A–G`. Match the PI's language, but keep the title, the eight numbered section headings and all locked labels unchanged. Ask only what the PI alone can decide, and ask 1–3 questions. Do not signal a preferred answer in the evidence summary. Fill model sections from actual run records only.
>
> 仅填写真实运行记录。缺席、未授权、超时、额度耗尽或没有有效输出的模型没有观点，**禁止代写、推测或补全其意见**。

### Decision Record

- **Decision ID:** `[decision_id]`
- **Trigger Category:** `Decision A` | `Decision B` | `Decision C` | `Decision D` | `Decision E` | `Decision F` | `Decision G`
- **Trigger, in one sentence:** `[specific event that requires the PI]`
- **Question ID(s) and Estimand Version(s):** `[Q001, version 1]`
- **Blocked Branches/Tasks:** `[only the branches or tasks that depend on this decision]`
- **Continuing Unblocked Work:** `[branches or tasks still able to proceed, or None]`
- **Created (UTC):** `[timestamp]`
- **Question Origin and Looks Taken:** `PRE-DATA` | `POST-DATA`; `[count and short summary]`
- **Holdout Status:** `NONE` | `LOCKED` | `OPENED` | `SPENT` | `NOT_FEASIBLE`

### Model Participation / 模型实际参与情况

| Model family | Actual status | Verified model ID | Output record | Counts as an independent voice? |
|---|---|---|---|---|
| Gemini | `[actual status]` | `[reported ID or UNVERIFIED]` | `[record ID or None]` | `[Yes / No, with reason]` |
| Claude | `[actual status]` | `[reported ID or UNVERIFIED]` | `[record ID or None]` | `[Yes / No, with reason]` |
| Codex | `[actual status]` | `[reported ID or UNVERIFIED]` | `[record ID or None]` | `[Yes / No, with reason]` |

Allowed status values: `AVAILABLE`, `NOT_INSTALLED`, `NOT_AUTHORIZED`, `DISABLED_BY_USER`, `AUTH_REQUIRED`, `QUOTA_EXHAUSTED`, `RATE_LIMITED_TRANSIENT`, `TIMEOUT`, `FAILED_UNCLASSIFIED`. Several roles played by one model family are one voice. A model with no output record is `ABSENT` in Section 四, whatever its status.

---

## 一、当前已发现什么

先写结论，再写依据。区分已观察到的事实与推断，并包含不利证据和无效结果。

- **当前判断（一句话）：** `[judgment and its weakest link]`

| 关键陈述 | `evidence_source` | `test_status` | 独立误差来源 | 证据编号 |
|---|---|---|---|---|
| `[支持性证据]` | `[OBSERVED / DERIVED / MODELLED / DOCUMENTED / INFERRED / HYPOTHESIZED]` | `[UNTESTED / REPRODUCED / CONTRADICTED / UNIDENTIFIABLE / UNAVAILABLE]` | `[source]` | `[ID]` |
| `[最强反对证据]` | `[tag]` | `[tag]` | `[source]` | `[ID]` |

- **尚未检查或无法确定：** `[item and how it limits the judgment]`

## 二、现在为什么需要您的判断

- **为什么证据或常规检验无法代替您的判断：** `[missing field knowledge, scientific priority, risk, cost or permission]`
- **不同答案会改变什么认识或管理行动：** `[belief or action]`
- **暂不决定的后果：** `[cost, delay or None; do not create false urgency]`

## 三、候选方案

方案的排列顺序不表示优先级。每个方案都要写出最强反对理由。删除未使用的行，但保留“暂缓”。

| 方案 | 具体内容 | 支持证据编号 | 最强反对理由 | 所需资源与可逆性 |
|---|---|---|---|---|
| `方案A` | `[option]` | `[evidence IDs or None]` | `[reason]` | `[cost; reversible or not]` |
| `方案B` | `[option]` | `[evidence IDs or None]` | `[reason]` | `[cost; reversible or not]` |
| `暂缓` | `[受影响分支保持搁置，其他工作继续]` | `[evidence IDs or None]` | `[reason]` | `[cost of waiting; reversible or not]` |

## 四、三个 Agent 的实际意见

只转述实际输出，并注明记录编号。某个 Agent 不可用或输出数为 0 时，删除其观点条目，只保留“未参与”一行；有有效输出时，删除“未参与”一行。

### Gemini

- **Gemini 实际状态与已验证模型ID：** `[status; model ID or UNVERIFIED]`
- **立场、主要理由与证据编号：** `[position, reason, output record and evidence IDs from the actual output]`
- **什么证据会改变该立场：** `[from the actual output, or Not stated]`
- **无有效输出时只写：** 未参与（`ABSENT`）：`[实际状态]`。无可报告观点。

### Claude

- **Claude 实际状态与已验证模型ID：** `[status; model ID or UNVERIFIED]`
- **立场、主要理由与证据编号：** `[position, reason, output record and evidence IDs from the actual output]`
- **什么证据会改变该立场：** `[from the actual output, or Not stated]`
- **无有效输出时只写：** 未参与（`ABSENT`）：`[实际状态]`。无可报告观点。

### Codex

- **Codex 实际状态与已验证模型ID：** `[status; model ID or UNVERIFIED]`
- **立场、主要理由与证据编号：** `[position, reason, output record and evidence IDs from the actual output]`
- **什么证据会改变该立场：** `[from the actual output, or Not stated]`
- **无有效输出时只写：** 未参与（`ABSENT`）：`[实际状态]`。无可报告观点。

## 五、当前仍然存在的争议

不要用票数表示可信度。模型意见一致也可能来自共同的训练资料。

| 分歧点 | 解释甲及证据 | 解释乙及证据 | 分歧性质 | 能够区分两者的最低成本检验 |
|---|---|---|---|---|
| `[dispute]` | `[position and evidence ID]` | `[position and evidence ID]` | `[事实 / 方法 / 价值取舍]` | `[test, or cannot be separated with present data]` |

若只有一个模型参与，写明“无跨模型比较”，并列出该模型自己提出的最强反对理由。若没有实质分歧，直接说明，不要制造争议。

## 六、综合建议及理由

默认只说明证据边界，不偏向任何方案。只有能够引用具体证据编号时，才可改写为倾向性建议。不得因方案排在首位或得到较多模型支持而推荐它。

- **现有证据能够支持：** `[bounded statement and evidence IDs]`
- **现有证据不能区分：** `[options or explanations that remain unresolved, and why]`
- **综合建议：** 现有证据不足以判定哪一方案更优，选择取决于第七节中需要您判断的事项。
- **若有证据支持倾向性建议，用以下内容替换上一条：** `[recommended option; evidence IDs; source of the recommendation; strongest reason against it; what would reverse it]`

## 七、需要您回答的问题

只保留1–3个问题。每个问题都应能由您直接回答，且不同回答会改变后续行动。删除未使用的问题。

1. **`[问题一]`**
   - 可选答案：`[方案A]` / `[方案B]` / `[暂缓]` / `[其他，请说明]`
   - 需要您判断的原因：`[field knowledge, scientific priority, risk, cost or permission]`
2. **`[问题二，可选]`**
   - 可选答案：`[答案甲]` / `[答案乙]` / `[其他，请说明]`
   - 需要您判断的原因：`[reason]`
3. **`[问题三，可选]`**
   - 可选答案：`[答案甲]` / `[答案乙]` / `[其他，请说明]`
   - 需要您判断的原因：`[reason]`

## 八、不同决定会导致什么后续研究

| PI决定 | 下一步研究 | 将停止或搁置的工作 | 成本与可逆性 | 仍然无法得出的结论 |
|---|---|---|---|---|
| `方案A` | `[action]` | `[work]` | `[cost; reversible or not]` | `[limit]` |
| `方案B` | `[action]` | `[work]` | `[cost; reversible or not]` | `[limit]` |
| `暂缓` | `[unblocked work continues]` | `[blocked branches remain on hold]` | `[cost of waiting]` | `[limit]` |

PI的选择决定工作方向，不改变证据标签，也不能使未经检验的结论成为已确认结论。

---

### PI Reply Record

Complete only after the PI replies. Silence or a timeout is not approval.

- **Verbatim Reply:** `[exact words]`
- **Reply Source:** `DIRECT_TERMINAL` | `HOST_RELAYED`
- **Interpretation Echoed Back and Confirmed:** `Yes` | `No` | `Pending`
- **Recorded (UTC):** `[timestamp]`
- **Branches Released / Marked `NOT_SELECTED`:** `[list]`
