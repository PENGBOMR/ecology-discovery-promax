# 13 Reframing, Triage and Decisions

Load this module when the open decision is whether to keep, change, rank or stop work, or how to delegate and hand it over. It is the primary module for Entry D.

## Entry D: Cold Start and De-Anchoring

| Tag | Seen before the first judgment | Permitted statement |
|---|---|---|
| `COLD` | Variables, design or methods only | "Independent of the stated conclusion" |
| `PARTIAL` | Some results, a title or a hint of the thesis | State exactly what was seen |
| `EXPOSED` | Main results or conclusions | "Informed by the conclusion"; no claim of independence |

When `COLD`, list 1–3 questions the design could answer, with the estimand and strongest rival for each. Freeze them, then read the author's thesis and compare. A mismatch is a prompt for discussion, not proof that the author is wrong. Tags never move back toward `COLD`, including after a new conversation or a reworded question.

Two tests reduce anchoring at any exposure level:

- **Outcome-flip test**: if the main result had the opposite sign, would the question still matter and the design still be judged sound? If the assessment depends on the preferred answer, separate the design from the story.
- **Sunk-cost removal test**: if these data had arrived free today, would this still be the best question for them? If no money had yet been spent, would the next step still be funded? Past effort may affect feasibility; it does not raise evidential value.

## Existing-Study Gate

Run this gate before proposing any alternative. It is separate from candidate triage.

| Decision | Use when | Output |
|---|---|---|
| `KEEP` (default) | Question, estimand and evidence align, even if the study is incremental, local or confirmatory | State why it is sound; offer no forced new story |
| `REVISE` | The question stands, but a claim, analysis, scope or missing check needs repair | Name the smallest sufficient repair |
| `REFRAME` | All three conditions below are met | State the new question, tag it `POST-DATA`, and disclose its origin |
| `SPLIT` | Two questions need different estimands, evidence or audiences, and each stands alone | Define both; do not divide one result into thin pieces |
| `STOP` | The central claim is refuted or cannot be identified by any feasible repair | Preserve usable data, methods and nulls |

**`REFRAME` requires all three:**

1. **Necessity**: the current central question cannot be repaired within its scope, or the evidence demonstrably answers a different construct or level.
2. **Support**: the new question has an identifiable estimand and at least one discriminating prediction, checked against serious rivals.
3. **Substance**: it changes what a reader would predict or do, survives the outcome-flip test, and remains meaningful after fashionable terms are removed.

A more exciting title is not a reason to reframe. If a condition is uncertain, use `REVISE` or `KEEP` and record the possible question separately as a `SPARK`. The founding data cannot confirm a reframed question. If a study was preregistered, report the original analysis whatever the new framing.

## New-Candidate Completion Gate

| # | Element | What to write | Required from |
|---|---|---|---|
| 1 | Scientific question | One answerable sentence; name the construct and estimand by `QUESTION` | `TENSION` |
| 2 | Existing understanding | Prior expectation, its source and reading depth | `TENSION` |
| 3 | Knowledge gap | What the closest prior work leaves unresolved | `QUESTION` |
| 4 | Scientific tension | Conflict between expectation and observation, theory or practice | `TENSION` |
| 5 | Novel contribution | What this would add beyond that prior work | `QUESTION` |
| 6 | Mechanism | Proposed process and the level at which it acts | `QUESTION` |
| 7 | Competing explanations | At least one serious rival; the full set, including `H0`, by `QUESTION` | `TENSION` |
| 8 | Falsifiable predictions | Observations on which the rivals differ | `QUESTION` |
| 9 | Available evidence | Evidence in hand, with data status and both evidence tags | `QUESTION` |
| 10 | Missing evidence and identifiability verdict (with required assumptions) | What is absent, and whether the claim can be settled without it | `QUESTION` |
| 11 | Decisive test | The separating test, first low-cost test and action map | `QUESTION` |
| 12 | Scientific consequence | Belief or decision that would change | `QUESTION` |
| 13 | Null-result value | What an informative null would teach, and the precision it needs | `QUESTION` |
| 14 | Scope | Population, spatial and temporal scale; independent unit by `QUESTION` | `TENSION` |
| 15 | Failure conditions | Results that would refute or retire the question | `QUESTION` |

- `TENSION` needs elements 1, 2, 4, 7 and 14. `QUESTION` needs all 15.
- `question_origin`, `looks_taken` and `exposure_status` are not elements. Track them in candidate metadata from creation, including at `SPARK`.
- For theory-first work, element 4 may be a theoretical conflict or an unobserved prediction. Label it as such.
- "Unknown" is acceptable at `TENSION`. At `QUESTION`, an unknown must have a plan that resolves it before major spending.
- **Merge duplicates (`D28`)**: merge candidates only when independent unit, target estimand and discriminating prediction wedge all match; preserve distinct mechanisms as separate hypotheses within an explicit observational-equivalence group if present contrasts cannot separate them, recording which added observation would break the tie.

## Five-Bucket Triage

| Bucket | Assign when | Required next step |
|---|---|---|
| `Ready to Advance` | All 15 elements are complete and the first test is feasible | Run the low-cost test |
| `High-Risk / High-Reward` | Payoff is large but a premise is doubtful | Cap time or cost and set a kill criterion |
| `Needs Supplemental Data` | A specific obtainable variable, contrast or unit is missing | Name it, its source and what it would decide |
| `Currently Unidentifiable` | Rivals predict the same observables under every available design | Name the observation or manipulation that would change this |
| `Recommend Stopping` | A check refutes it, no answer matters, or prior work resolves it at `FULL-TEXT` depth | Record why, and what would reopen it |

A `SPARK` is not triaged. `Currently Unidentifiable` describes present means, not scientific worth.

## Optional 100-Point Scaffold (Default Off)

Use only on user request or to compare at least two gate-passing `QUESTION` candidates. It organizes disagreement; it does not measure truth.

| Dimension | Weight | Dimension | Weight |
|---|---:|---|---:|
| Scientific importance | 15 | Falsifiability | 10 |
| Belief-revision potential | 15 | Generalizability and scope boundaries | 10 |
| Originality | 10 | Feasibility | 5 |
| Mechanistic identifiability | 15 | Null-result value | 5 |
| Data uniqueness | 10 | Long-term research potential | 5 |

1. **Gate first.** Do not score candidates that are incomplete, refuted or `Currently Unidentifiable`.
2. **Commit weights** before rating. The defaults may be adjusted by research genre, such as applied or decision work, a monitoring data asset, or theory. State the reason, keep the total at 100 and use one set for all candidates compared. Later changes require re-rating all candidates and a note.
3. **Write the evidence sentence first**, then choose `Low 0%`, `Medium 50%` or `High 100%`. No sentence, no rating. Intermediate values are not allowed.
4. **Use `N/A`** only when a dimension cannot apply, such as `Data uniqueness = N/A` for a purely `PRE-DATA` Question-first or Theory-first candidate. Score = 100 × earned points / applicable points. Missing knowledge is not `N/A`: `Originality` without a literature search is `UNVERIFIED`. Then withhold the single total, or report the range from rating it `Low` to rating it `High`.
5. **No compensation.** A candidate rated Low on mechanistic identifiability cannot rank above one rated Medium or High, whatever its novelty or importance.
6. **Check stability.** Vary each weight by a stated amount, such as ±20%, renormalize and re-rank. If the order changes, report a tie and the judgment that drives it.
7. **Report ranks and reasons**, not small score differences. Never translate a score into journal odds, acceptance probability or researcher quality.

## Leverage for Real Decisions

Ask what a manager, farmer, conservation body or agency would do differently under each answer. If every answer leads to the same action, claim scientific value but not decision value.

| Pattern to seek | Question | Illustration |
|---|---|---|
| Rank reversal | Does the priority order of places, species or actions change? | Reserves ranked by species count differ from those ranked by extinction prevented per cost |
| Pathway trade-off | Does cutting one loss shift it to another pathway? | Less surface runoff from a tile-drained field, but more dissolved nutrient leaving through drains |
| Leakage | Does the pressure move outside the assessed boundary? | Closing one fishing ground raises effort in the next |
| Threshold | Does the preferred action change past a limit? | Lower stocking restores grass only before the seed bank is lost |
| Distribution | Who bears the cost or risk? | Upstream measures benefit downstream users |

Use a boundary wide enough to include the major alternative pathways, and compare them in common units where that is meaningful. A better mean prediction has no decision value if it leaves the choice unchanged. Conversely, a modest effect can matter near a threshold. State uncertainty about costs, feasibility and values. Evidence can inform a value choice but cannot make it.

## Collaboration, Delegation and Handoff

**Discussion Mode** is the default. Elicit the researcher's view first, except in Entry D when `COLD`. Offer at most 3 distinct seeds, recommend one next step, and let the human choose direction. **Autonomous Mode** requires explicit authorization. Work within the stated files, budget and permissions; log assumptions; stop before external transmission, major commitment or a changed question.

**Delegation** uses [../templates/local-agent-prompt.md](../templates/local-agent-prompt.md). Write each prompt for the present task:

- Give the question, permitted files, required checks and return format.
- Do not reveal the preferred answer. Ask for the strongest contrary evidence and allow "cannot determine".
- State whether the agent is `COLD`, `PARTIAL` or `EXPOSED`. Agents sharing materials or a base model are not independent evidence.
- Include only the minimum confidential content, with consent.

**Deliverables** are generated on demand. Choose the fewest that serve the user's next action:

- Mapping: `research_assets.md`, `literature_landscape.md`, `knowledge_gaps.md`, `anomaly_registry.csv`
- Reasoning: `scientific_questions.md`, `competing_hypotheses.md`, `evidence_matrix.csv`, `decisive_tests.md`
- Planning: `research_priorities.md`, `research_roadmap.md`, `local_agent_prompt.md`, `discovery_handoff.json`

**Handoff** uses [../templates/discovery-handoff.json](../templates/discovery-handoff.json) and is unilateral:

1. A human requests or approves it. Set `human_authorized` to `true` only after that approval.
2. Keep `open_after_cold_read: true`, so the recipient judges the primary material before reading this file.
3. Carry origin, exposure, `looks_taken`, contrary evidence and failure conditions unchanged. Include no scores or journal targets.
4. `hop` starts at 1 and may not exceed 2 for a `question_version`. Hop 2 requires new authorization and non-empty `new_information_since_last_hop`.
5. A cosmetic rewrite does not create a new version. A changed estimand, population or core contrast does.
6. At the limit, or when there is no new information, stop and return the unresolved disagreement to the human.
