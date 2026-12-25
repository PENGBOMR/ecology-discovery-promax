# Competing Hypotheses and Discriminating Wedge Matrix

> **Usage rule:** Generate on demand when a `QUESTION`-tier direction faces two or more serious competing (or coexisting) explanations across multiple observational or experimental contrasts. Do not manufacture strawman hypotheses or pad to a fixed count (`H0`–`H2` often suffice). Note explicitly when mechanisms can coexist so the estimand becomes relative partitioning or regime switching rather than winner-take-all.

- **Focal Question & Target Estimand:**
- **Question Origin & Exposure (sticky):** `PRE-DATA` | `POST-DATA` (`looks_taken`: ...) ; `COLD` | `PARTIAL` | `EXPOSED`
- **Coexistence Structure:** `Mutually exclusive` | `Potentially coexisting (partitioning / regime-switching)`

## 1. Mechanism Definitions and Pre-Specified Auxiliary Assumptions

| ID | Explanation Class | Specific Generative Mechanism | Auxiliary Assumptions Required for Valid Test | Current Evidence (`evidence_source` x `test_status`) |
|---|---|---|---|---|
| `H0` | Baseline / No new mechanism | `[Null, known process, sampling selection, or proxy/algebraic artifact]` | `[e.g., Procedural cage control matches open water flow within 10%]` | `[e.g., DERIVED x UNTESTED]` |
| `H1` | Focal ecological mechanism | `[State variables, flux/rate law, and physical/biological pathway]` | `[e.g., Manipulation alters focal driver without lethal pH/oxygen side-effect]` | `[e.g., HYPOTHESIZED x UNTESTED]` |
| `H2` | Competing mechanism / turnover | `[e.g., Species sorting / selective mortality / abiotic confounder]` | `[e.g., Tagged survivors and new recruits both censused]` | `[e.g., OBSERVED x UNTESTED]` |

## 2. Directional / Functional Prediction Wedge Matrix

Prioritize contrasts where hypotheses predict **opposite signs** or **rank reversals**. When predictions differ only in magnitude or exponent (e.g., `2/3` vs `3/4`), verify measurement precision before running the test (`references/07-identification-and-tests.md`).

| Observable Contrast / Regime | `H0` Prediction | `H1` Prediction | `H2` Prediction | Separates Which Pair? | Escalation Step (`references/07`) |
|---|---|---|---|---|---|
| `[Contrast A: e.g., Procedural vs. open control]` | `[Persists (+)]` | `[0]` | `[0]` | `H0` vs `{H1, H2}` | `Step 2 (Existing-data premise)` |
| `[Contrast B: e.g., Tagged persisting individuals]` | `[0]` | `[Strong (+)]` | `[Near 0]` | `H1` vs `H2` | `Step 4 / Step 5 (Archival or pilot)` |
| `[Contrast C: e.g., Orthogonal resource stratum]` | `[0]` | `[Reverses (-)]` | `[Remains (+)]` | `H1` vs `H2` (Decisive) | `Step 5 / Step 6 (Corner or full test)` |

## 3. Pre-Committed Action Map (Freeze Before Inspecting Test Results)

- **Matches `H1` and excludes `H0`, `H2`:** `H1` survives risky test; test generality across an independent error source.
- **Matches `H2` and excludes `H1`:** Retire or demote `H1`; re-center inquiry on `H2` at its proper ecological level.
- **Both `H1` and `H2` contribute:** Quantify partitioned shares and identify the state variable governing regime switching.
- **Practical equivalence to `H0` (prospective design adequacy requires planned `MDE < Delta` at stated power/alpha recorded separately; realized statistical equivalence requires the entire realized interval / TOST inside prespecified two-sided bounds `[-Delta, +Delta]`—or realized upper confidence bound `< +Delta` to rule out increases `>= +Delta`, or realized lower confidence bound `> -Delta` to rule out decreases `<= -Delta`—plus positive control confirming assay sensitivity):** Stop new-mechanism story; report artifact fix or informative null boundary (neither planned MDE nor a passing positive control establishes equivalence if the realized bound fails the directional or two-sided criterion).
- **Imprecise / wide interval:** Test did not decide; improve design precision or stop—never lean on an noisy sign.
- **Control or auxiliary check fails:** Test is invalid; repair apparatus/assay before interpreting biological outcomes.
- **Predicted by no listed rival:** Hypothesis set is incomplete; return to `references/03-anomaly-triage.md` and tag new ideas `POST-DATA`.
