# Research Design `v01`

> **Usage rule:** Save the completed design as `RESEARCH_DESIGN_v01.md` after a `GO` verdict and the PI's `Decision F` record. Complete all 24 sections; write `Not applicable — [reason]` or `Unknown — [plan and deadline to resolve]` instead of deleting one. After freezing, never overwrite this version: any edit creates `v02` and an entry in Section 21.
>
> Sections **4, 5, 16 and 20** are `LEDGER-GENERATED`. With the coordinator, do not edit them by hand. Without it, transcribe them from the dated manual log and mark them `MANUAL TRANSCRIPTION`.

- **Working Title:** `[neutral title that does not presume the result]`
- **Question ID:** `[Q001]`
- **Design Version and Freeze Date (UTC):** `v01`; `[timestamp]`
- **Design SHA-256:** `[hash recorded in the external manifest after freezing]`

---

## 1. Decision Authority & Study Status

- **`Decision F` record:** `[decision_id, date and reply source]`
- **PI authorization, verbatim:** `[exact words]`
- **What was authorized:** `[design freeze / holdout opening / both]`
- **Study status:** `Planned` | `In progress` | `Existing study under KEEP or REVISE`
- **Hard gates:** `G1 [status]`; `G2 [status]`; `G3 [status]`; `G4 [status]` *(all four must be `PASS` for `GO`)*

## 2. Core Scientific Question

`[One answerable sentence naming the system, contrast and outcome.]`

- **Tension sentence:** Under condition `[C]`, mechanism `[X]` predicts `[P]`, while rival `[Y]` predicts `[Q]`; test `[T]` separates them.

## 3. Theoretical Background, `FULL-TEXT` Literature Synthesis & Scientific Tension

| Source and verified identifier | Reading depth | Estimand and scope | What it establishes | What it leaves open |
|---|---|---|---|---|
| `[source]` | `FULL-TEXT` / `ABSTRACT` / `RECORD-ONLY` | `[scope]` | `[finding]` | `[gap]` |

- **Search coverage and limits:** `[registers, dates, reverse search; LITERATURE_UNAVAILABLE if applicable]`
- **Originality:** `[bounded statement, or UNVERIFIED]`
- **Scientific tension:** `[expectation versus contradiction or untested assumption]`

Do not cite `MEMORY` items as sources.

## 4. Question Origin & Append-Only `looks_taken` Ledger

> `LEDGER-GENERATED` from `looks.jsonl`.

- **Question origin (sticky):** `PRE-DATA` | `POST-DATA`
- **Total looks by kind:** `[counts]`

| Look ID | Time (UTC) | Partition | Variables, subgroup or model examined | Result visible? | Linked test |
|---|---|---|---|---|---|
| `[ID]` | `[time]` | `discovery` / `holdout` / `independent` | `[description]` | `Yes` / `No` | `[TEST_ID or None]` |

Data that inspired a `POST-DATA` question cannot confirm it. Once the discovery data have been profiled, **both** `PRE-DATA` and `POST-DATA` questions require an unseen `holdout` or `independent` partition for confirmation. The `PRE-DATA` tag also requires registration before any look at the variables and the PI's explicit attestation; it does not exempt a question from this rule.

## 5. Participant Exposure History & Multi-Agent Independence Record

> `LEDGER-GENERATED` from provenance and session records.

| Participant or model family | Reported model | Status | Exposure | Context kind | File reach | Freeze order / cycle | Isolation grade |
|---|---|---|---|---|---|---|---|
| `[participant role or family]` | `[ID or UNVERIFIED]` | `[actual status]` | `COLD` / `PARTIAL` / `EXPOSED` | `[kind]` | `[reach]` | `[order / cycle]` | `[grade]` |

- **Independent voice count:** `[one per model family, regardless of roles]`
- **Absent participants:** `[status only; no attributed opinion]`

## 6. Ecological Constructs & Operational Definitions

| Construct | Operational definition | Indicator or proxy | What the indicator does not capture |
|---|---|---|---|
| `[construct]` | `[definition]` | `[indicator]` | `[limit]` |

## 7. Formal Statistical / Physical Estimands (`estimand_id`, `estimand_version`, `b_W` vs `b_B`)

- **`estimand_id` and `estimand_version`:** `[ID]`; `[version]`
- **Definition:** `[contrast, outcome, population, scale, period and natural unit]`
- **Within–between form, if clustered:** `y_ig = a + b_W (x_ig - mean_g(x)) + b_B mean_g(x) + u_g + e_ig`
- **Target coefficient:** `b_W` | `b_B` | `both` | `other physical or statistical quantity`
- **Why this estimand answers Section 2:** `[reason]`

A new estimand version invalidates earlier pilot survival, falsification passes and `GO` verdicts.

## 8. Primary Mechanistic Hypothesis & System Axioms

- **Mechanism:** `[state variables, process and level of action]`
- **System axioms:** `[mass or energy balance, demographic accounting, stoichiometric or physical limits]`
- **Boundary conditions:** `[where the mechanism should fail]`

## 9. Competing & Coexisting Hypotheses (`H0..Hk`)

| ID | Explanation | Relation | Strongest current evidence for it | Evidence tags |
|---|---|---|---|---|
| `H0` | `[strongest account without a new mechanism]` | `competing` / `coexisting` | `[evidence]` | `[source x status]` |
| `H1` | `[focal mechanism]` | `competing` / `coexisting` | `[evidence]` | `[source x status]` |
| `H2` | `[strongest rival]` | `competing` / `coexisting` | `[evidence]` | `[source x status]` |

If explanations can coexist, define how their contributions will be partitioned.

## 10. Orthogonal Prediction Wedge Matrix & Forbidden Observations

| Contrast or regime | `H0` | `H1` | `H2` | Pair separated | Precision needed |
|---|---|---|---|---|---|
| `[contrast]` | `[↑ / ↓ / 0 or value]` | `[prediction]` | `[prediction]` | `[pair]` | `[natural units]` |

- **Forbidden by `H1`:** `[observation that would refute it]`
- **Forbidden by the strongest rival:** `[observation that would refute it]`

## 11. Data Assets, Lineage & 11-Class Relational Data-Status Table

| Asset and version | Lineage and shared inputs | Claim supported | Data status for this claim | Error source | Fingerprint |
|---|---|---|---|---|---|
| `[neutral label]` | `[raw → processed; upstream products]` | `[claim]` | `[one of 11 classes]` | `[source]` | `[hash and coverage]` |

Use workspace-relative references only.

## 12. Sampling Hierarchy & 4-Number Information Count (`rows`, `units`, `driver_levels`, `error_sources`)

- **Hierarchy:** `[site > plot > individual > repeated reading]`

| Partition | `rows` | `units` | `driver_levels` | `error_sources` |
|---|---:|---:|---:|---:|
| Discovery | `[n]` | `[n]` | `[n]` | `[n]` |
| Holdout (unopened) | `[n from split record]` | `[n from split record]` | `LOCKED / UNINSPECTED` | `[n from provenance]` |
| Independent, if any | `[n]` | `[n]` | `[n, or LOCKED / UNINSPECTED if unseen]` | `[n]` |

> **Warning:** Do not inspect unopened holdout values to complete this table. `driver_levels` on an unopened holdout stays `LOCKED / UNINSPECTED` until Section 16 is executed. Report the value afterwards with the confirmatory results, without overwriting this frozen version.

## 13. Target vs. Sampled Population, Spatiotemporal Support & Inclusion/Exclusion Rules

- **Target population:** `[population named in the claim]`
- **Sampled population:** `[population that could enter the sample]`
- **Spatial grain and extent; temporal grain and period:** `[support]`
- **Inclusion rules:** `[rules]`
- **Exclusion rules, fixed before outcome inspection:** `[rules]`
- **Transport limit:** `[where the result should not be applied]`

## 14. Variable Dictionary, Units, Measurement Error & Missing-Data Mechanism

| Variable | Role | Unit | Valid range | Measurement error | Missingness and likely mechanism |
|---|---|---|---|---|---|
| `[name]` | `[outcome / driver / covariate / grouping]` | `[unit]` | `[range]` | `[magnitude and source]` | `[proportion; mechanism or Unknown]` |

## 15. Structural/Practical Identification Assumptions & Scale/Turnover Accounting Plan

- **Structural verdict and assumptions:** `[verdict; assumptions]`
- **Practical verdict:** `[precision, contrast and overlap]`
- **Confounding and reverse causation:** `[threat → design or analysis response]`
- **Scale accounting:** `[within versus between units; aggregation level]`
- **Turnover accounting:** `[persisting units, recruits, losses and composition change]`

| Assumption | Independent check | Consequence if it fails |
|---|---|---|
| `[assumption]` | `[check]` | `[stop, narrow or repair]` |

## 16. Confirmatory Validation & Holdout Protocol

> `LEDGER-GENERATED` from `holdout.jsonl`.

- **Holdout status:** `NONE` | `LOCKED` | `OPENED` | `SPENT` | `NOT_FEASIBLE`
- **Split unit and linked tables covered:** `[unit; tables]`
- **Registered question family:** `[question IDs]`
- **Primary script SHA-256 for each question:** `[hashes]`
- **Openings:** `[count, times and Decision F record]`
- **Independence limits:** `[shared sites, years, instruments, teams or products]`

The holdout opens once for the registered family and is then permanently `SPENT`. A crash rerun is allowed only with the identical script and no visible result. A pilot can reach `SURVIVED_PILOT_SCREENING` at most. `CONFIRMED_WITHIN_SCOPE` requires every `may_confirm` condition on an unseen `holdout` or `independent` partition.

If validation is `NOT_FEASIBLE`, state that this design cannot yield a confirmed claim and name the smallest dataset that could.

## 17. Primary Confirmatory Model Specification vs. Secondary/Exploratory Analyses

- **Primary model:** `[equation, error structure and grouping terms]`
- **Primary metric:** `[one effect size with interval, in natural units such as g C m-2 yr-1 or individuals per plot]`
- **Decision rule:** `[threshold or interval rule and its ecological justification]`

| Analysis | Class | Purpose | May it support confirmation? |
|---|---|---|---|
| `[primary analysis]` | `Primary confirmatory` | `[purpose]` | `Only through Section 16` |
| `[analysis]` | `Secondary` | `[purpose]` | `No, unless registered in the same family` |
| `[analysis]` | `Exploratory` | `[purpose]` | `No` |

Standardized effects may accompany natural-unit effects but do not replace them.

## 18. Positive Controls, Unit-Matched Negative Controls & Pre-Committed Auxiliary Checks

| Control or check | Target threat or rival | Unit permuted, compared or treated | Expected signature | Action if it fails |
|---|---|---|---|---|
| Positive control | `[loss of sensitivity]` | `[unit]` | `[known effect recovered]` | `[repair before interpretation]` |
| Negative control | `[bias or rival]` | `[must match the independent unit]` | `[null signature]` | `[action]` |
| Auxiliary check | `[assumption]` | `[unit]` | `[expected value or range]` | `[action]` |

Row-level shuffling is not valid when plots, sites, individuals or years are the independent units.

## 19. Missing-Data Handling & Estimand-Preserving Sensitivity Suite

- **Primary missing-data method and its assumption:** `[method; assumption]`
- **Plausible departure from that assumption:** `[scenario and range]`

| Sensitivity analysis | What changes | Is the estimand preserved? | Result that would weaken the claim |
|---|---|---|---|
| `[analysis]` | `[choice]` | `Yes` / `No — report as a separate estimand` | `[result]` |

Compare specifications on the same observations where possible.

## 20. Family-Wise Multiplicity Accounting (`PARENT_TEST_ID` tree & adjustment rule)

> `LEDGER-GENERATED` from `tests.jsonl`.

| `TEST_ID` | `PARENT_TEST_ID` | `ESTIMAND_VERSION` | `PARTITION` | Status | Outcome, including null or failed runs |
|---|---|---|---|---|---|
| `[ID]` | `[parent or None]` | `[version]` | `[partition]` | `[status]` | `[outcome]` |

- **Confirmatory family and size:** `[tests; number]`
- **Adjustment rule, fixed before opening the holdout:** `[rule]`
- **Abandoned variants:** `[list or None]`

## 21. Unresolved Disagreements, Limitations & Version Change Log (`v01..vNN`)

| Disagreement | Positions and evidence IDs | Test that would settle it | Effect on this design |
|---|---|---|---|
| `[dispute]` | `[positions]` | `[test]` | `[effect]` |

- **Principal limitations:** `[limits that affect interpretation]`

| Version | Date (UTC) | Change and reason | Made before or after which looks? | Estimand changed? | Authorized by |
|---|---|---|---|---|---|
| `v01` | `[date]` | Initial frozen design | `[look IDs]` | `No` | `[decision_id]` |

## 22. Minimum Detectable Effect (MDE), Pre-Committed Result -> Action Map & Hard Stop/Failure Rules

- **Smallest effect that would matter (`Delta`) and prespecified equivalence bounds:** `[two-sided [-Delta, +Delta], upper bound < +Delta to exclude increases >= +Delta, or lower bound > -Delta to exclude decreases <= -Delta, in natural units with ecological/management reason]`
- **Planned MDE under the actual sampling hierarchy:** `[MDE, power, alpha/error rate and method — recorded separately from the realized interval]`
- **Equivalence test & realized-interval criterion:** `[two-sided: entire realized interval / TOST inside [-Delta, +Delta]; one-sided non-increase: realized upper confidence bound < +Delta; one-sided non-decrease: realized lower confidence bound > -Delta; a passing positive control does not replace the equivalence test]`
- **Can a null be informative?** `Yes` | `No` — `[separate prospective design adequacy (planned MDE < Delta at stated power/alpha) from post-data statistical interpretation (whether the realized interval satisfies the prespecified two-sided or side-specific directional equivalence bound above)]`

| Result | Interpretation permitted | Action committed in advance |
|---|---|---|
| Matches `H1` and excludes its rivals | `[bounded support]` | `[action]` |
| Matches a rival | `[H1 retired or demoted]` | `[action]` |
| Indicates coexistence | `[partitioned contributions]` | `[action]` |
| Practical equivalence null | `[entire realized interval inside [-Delta, +Delta], upper bound < +Delta, or lower bound > -Delta as prespecified]` | `[action]` |
| Imprecise | `[undecided; not evidence of no effect]` | `[improve precision or stop]` |
| Control or auxiliary check fails | `[test invalid]` | `[repair before interpretation]` |
| Predicted by no listed hypothesis | `[hypothesis set incomplete]` | `[new idea tagged POST-DATA]` |

- **Hard stop rules:** `[result, cost, safety, data-quality or time limit]`

## 23. Compute/Fieldwork Roadmap, Permits, Ethics, Provider-Sharing Consent & Privacy Rules

| Stage | Task | Dependency | Cost or effort | Go/stop checkpoint |
|---|---|---|---|---|
| `[1]` | `[task]` | `[dependency]` | `[estimate and basis, or Unknown]` | `[checkpoint]` |

- **Permits and land or community permissions:** `[required, obtained or Not applicable]`
- **Ethics, animal welfare and field safety:** `[requirements]`
- **Provider-sharing consent:** `[provider → NONE / BRIEF_ONLY / BRIEF_AND_AGGREGATES / ROW_LEVEL; ROW_LEVEL requires Decision G]`
- **Privacy rules:** `[sensitive species, coordinates, people and unpublished results]`

## 24. Six-File Scientific Figure (`figures/FIGxxx/`) & Deliverable Blueprint

| Figure ID | Question answered | Data partition | Plot and uncertainty shown | Result that would contradict the focal hypothesis |
|---|---|---|---|---|
| `FIG001` | `[question]` | `[partition]` | `[plot; interval definition; independent n]` | `[result]` |

Each figure folder contains these six files:

```text
figures/FIG001/
  figure.png       (or figure.svg)
  data.csv         (exact plotted values; no unapproved sensitive rows)
  plot.py          (rebuilds the figure from data.csv using relative paths)
  caption.md       (variables, units, independent n, partition and uncertainty)
  statistics.csv   (estimates, intervals, natural units, tests and controls)
  conclusion.md    (supported statement, evidence tags and what it does not show)
```

- An incomplete bundle blocks export. If `data.csv` would expose sensitive row-level records, obtain `Decision G` or omit the figure and state why.
- **Companion views:** `ANALYSIS_PLAN.md`, `VALIDATION_PLAN.md`, `RESEARCH_ROADMAP.md`. If they conflict with this design, the frozen design governs.
- **Package:** `RESEARCH_HANDOFF.zip` contains only approved deliverables and `MANIFEST.json`. It excludes raw data, internal state, local configuration and private memory.
