# 07 Identification and Tests

Load this module, the primary one for Entry B (Question-first), when the open decision is whether the evidence can settle a claim, and which test to run first. If the question itself is still unformed, start with [05-question-generation.md](05-question-generation.md).

## The Goal Determines the Estimand

Write the estimand before choosing a model: *which contrast, in which outcome, among which units, over which scale and period?* Description, prediction, causal effect and mechanism are different goals. A model that predicts well may say nothing about what an intervention would do.

### Principle 4: within-group and between-group contrasts differ

Suppose litter decomposition is measured in many plots at each of 20 sites.

| Contrast | Question answered | Information comes from |
|---|---|---|
| Within site | Do wetter plots decompose faster than drier plots at the same site? | Plots within sites |
| Between sites | Do wetter sites decompose faster than drier sites? | 20 sites |

The slopes may differ in size or sign because plot moisture reflects microtopography while site moisture reflects climate, vegetation and soil history.

- **Fixed site effects** use only within-site variation.
- **A random site intercept with an undecomposed predictor** generally yields a weighted blend of both contrasts. Weights depend on variance components and group sizes.
- **Site mean plus within-site deviation** estimates the two contrasts separately.

Switching among these specifications changes the estimand. A changed coefficient is therefore not a failed sensitivity test, and an unchanged one is not proof of robustness. Choose the contrast that matches the question, then model the full sampling hierarchy so that uncertainty reflects the level at which the driver varies.

### Principle 5: report size against an ecological scale

With a large sample, trivial effects have tiny p-values. Report:

1. the effect in natural units, with an interval;
2. a reference scale, such as seasonal amplitude, natural among-year variation, measurement error, or a management threshold;
3. incremental explained variance beyond established predictors, evaluated on suitable held-out units;
4. the smallest effect that would matter, justified independently of the result.

Explained variance depends on the sampled range, so do not treat it as a mechanism's importance everywhere.

### Principle 6: space and environment are confounded

Nearby sites share climate, soils, history and observers. Ask whether the driver varies independently of spatial position.

- Residual autocorrelation biases uncertainty estimates. An unmeasured spatial cause biases the effect itself. These are separate problems.
- A spatial smooth or random term mitigates unmeasured spatial confounding **only when the unmeasured confounder varies at coarser spatial scales than the focal driver variation** (scale separation). Otherwise it alters the spatial frequency of the estimand, and may absorb part of the true effect, without guaranteeing deconfounding. Report why it was added and which scales were assumed.
- Spatially blocked validation tests transfer to other places. It does not remove confounding.
- Useful remedies include paired sites across a sharp boundary, overlap within environmental strata, or manipulation.

## Can the Quantity Be Identified?

| | Structural non-identifiability | Practical non-identifiability |
|---|---|---|
| Meaning | Different parameter values imply the same distribution of observable data | Values differ in principle, but this sample barely distinguishes them |
| Example | Only the product of ingestion rate and assimilation efficiency enters the growth data | Both rates are separable, but all measurements lie on the saturated part of the curve |
| Will more of the same data help? | No | Possibly, though a wider range is often more useful than more rows |
| Remedy | A new type of observation, a manipulation or a defensible external constraint | More informative conditions, better precision or a simpler estimand |

**Diagnostics (score statistical rank, practical precision, and causal identification separately)**:

- **Statistical rank (structural)**: exact algebraic aliasing, $|r|=1$ proportionality across all accessible units, or singular observation equations ($\det = 0$) imply `Currently Unidentifiable` (`NOT_IDENTIFIABLE`) at any sample size.
- **Practical precision**: severe near-collinearity (e.g., $r = 0.97$, where $\det = 1 - r^2 > 0$ with large variance inflation), narrow driver support, or curve saturation limits precision (`PRACTICALLY_LIMITED` / `Needs Supplemental Data` when orthogonal variation or experimental manipulation can be added) without implying exact rank deficiency.
- **Causal identification**: unmeasured shared confounders (e.g., single-source discharge driving multiple solutes and unmeasured stressors) block causal attribution even when statistical rank is full; evaluate via DGP simulation, likelihood profiles, and prior–posterior comparison.

**Priors do not create evidence.** With weak data and an informative prior, the posterior mainly restates the prior. That may be a legitimate synthesis if the prior is sourced and the dependence is shown. It must not be presented as something these data revealed. Along a structurally unidentified direction, the prior still governs the answer even with unlimited data.

**No method stacking.** Structural equation models, causal forests, neural networks, hierarchical Bayes or ensembles cannot recover a contrast missing from the design. Before adding a method, name the assumption or information it contributes. If it contributes neither, assign `Currently Unidentifiable` and specify the missing observation.

## Origin Limits What a Test Can Show

| Evidence used | `PRE-DATA` question | `POST-DATA` question |
|---|---|---|
| Same dataset | Can test it if the analysis was fixed before outcomes were seen | Can falsify, screen artifacts, check construct or estimand sensitivity, or narrow scope; **can never confirm** |
| Unexamined held-out data | Can test it | Can test it if selection never touched the holdout; generality is limited to shared conditions and error sources |
| Independent dataset or error source | Can test it and its generality | Can test it and its generality |

The hypothesis was selected because it fits the founding data, so a good fit there was already expected. Cross-validation, bootstrapping and alternative models reuse the same accidents of sampling. Record `looks_taken`: outcomes viewed, subgroups tried, models compared and exclusions changed. If the count is unknown, say "unknown, more than one".

A random split of rows is not an independent holdout when rows share sites, dates or instruments. Split by the unit that carries the shared error. A holdout already viewed is no longer unexamined.

## Flexible Escalation Ladder

Climb only while the answer could still change the decision.

| Step | Typical question | Stop or redirect if |
|---|---|---|
| 1. Paper, dimensional and identity check | Do units balance? Is the result built into the formula? | The pattern is arithmetic |
| 2. Small existing-data premise check | Does the driver vary? Do the groups overlap? | The premise is false |
| 3. **Synthetic DGP Simulation under actual sampling design** | Can the planned analysis recover known truths and separate rivals? | It cannot, even under favorable assumptions |
| 4. Independent archival or public data | Does the prediction hold with another error source? | It is contradicted at adequate precision |
| 5. Pilot or high-leverage corner observation | What happens where the rivals differ most? | One rival is eliminated or the method fails |
| 6. Full study | How large and general is the effect? | Pre-set failure conditions are met |

**What step 3 requires.** Generate data under `H0` and each rival using the real number of units, driver levels, missingness, measurement error and clustering. Apply the exact planned analysis. Report false-alarm rate, bias, interval coverage and how often rivals are correctly separated. Success shows that the design works *if the simulated world is adequate*. It is not evidence for the hypothesis.

**Permission to jump:**

- **Structural observational collinearity**: if drivers never vary separately in accessible data, skip steps 3–4 and go to a manipulation or a rare natural contrast.
- **Imminent ephemeral event**: before a flood, fire, dam removal or bloom, collect the baseline now. Capture broad, low-regret measurements and archive samples, then refine the question. Do not predate that refinement.

Safety, permits, ethics and irreversible impacts still apply when steps are skipped.

## Design the Test

**Minimum viable test (MVT)**: the least costly check that could change the next decision. **Decisive test**: the observation that best separates the leading rivals under credible assumptions. One study may be both, but an MVT often checks only the premise.

| Component | Specification |
|---|---|
| Positive control | A case where the effect should appear, showing the method can detect it |
| Negative control | An outcome or exposure that shares likely biases but should not respond to the mechanism |
| Sensitivity analysis | Alternatives that keep the estimand fixed while varying defensible assumptions such as error model, filter or detection rate |
| Informative null | Prespecified equivalence region set to the smallest ecologically relevant effect $\Delta$, planned MDE (recording MDE, power, and $\alpha$ separately from realized results), AND realized directional/two-sided uncertainty bounds: for **two-sided practical equivalence**, the entire realized interval (or formal TOST) must lie inside $[-\Delta, +\Delta]$; to **exclude increases $\ge +\Delta$**, the realized upper confidence bound must lie below $+\Delta$; to **exclude decreases $\le -\Delta$**, the realized lower confidence bound must exceed $-\Delta$. A passing positive control proves assay sensitivity but never replaces the equivalence test |

A change in population, scale, response or contrast is a new analysis of a new estimand, not a sensitivity check. Calculate the minimum detectable effect from design and variance information, not from the observed effect. A non-significant result with a wide interval is unresolved, not evidence of absence.

### Commit to an action map before seeing results

| Result | Interpretation | Action |
|---|---|---|
| Matches `H1`; excludes `H0` and other rivals | `H1` survives a risky test | Test generality with another error source |
| Matches a rival | Preferred idea loses | Revise or retire it |
| Practical equivalence met (entire interval inside $[-\Delta, +\Delta]$, upper bound $< +\Delta$ for non-increase, or lower bound $> -\Delta$ for non-decrease) | Effect in the excluded region ($\ge +\Delta$, $\le -\Delta$, or outside $[-\Delta, +\Delta]$) ruled out here | Stop, or state a new boundary prediction |
| Imprecise | Test did not decide | Improve the design or stop; do not lean on direction |
| A control or auxiliary check fails | Test is invalid | Repair before interpreting |
| Predicted by no rival | Hypothesis set is incomplete | Return to anomaly triage; tag new ideas `POST-DATA` |

If every row leads to the same action, the test is not worth running for this decision.

### Principle 7: audit prescriptions, including expert and AI advice

Seniority, consensus and fluent explanation do not validate a proposed fix. For every recommended control, model or measurement, ask:

1. Which specific threat does it address, and is that threat present?
2. Does it preserve the estimand?
3. What new bias, cost or assumption does it introduce?
4. Would its result change the conclusion?
5. Is a cheaper alternative equally informative?

Judge the diagnosis and the prescription separately. A correct concern can come with a poor remedy. Apply the same questions to this skill's suggestions, and say when an expert's proposal is better.

## Useful Endpoints

Return an identifiability verdict, the assumptions it needs, the next test and its action map. For field implementation, load [08-field-and-experiments.md](08-field-and-experiments.md).
