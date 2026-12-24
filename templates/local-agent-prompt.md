# Dynamic Local Research Agent Task Brief (Neutral Delegation Blueprint)

> **Anti-boilerplate rule:** Generate a local agent prompt **only** when local files/code are inaccessible to the current session or the user requests an autonomous local execution brief. **Never** copy a fixed 5-, 7-, or 9-question checklist. Derive tasks backward from the specific unknowns that could change the current scientific decision (`1` task is valid if only `1` local fact is needed, including at `SPARK`/`TENSION` for neutral asset audits). **Never state which outcome is "preferred" or "publishable"**—keep wording neutral so the local executor is not coached toward confirming a pet hypothesis.

---

## 1. Provenance, Exposure, and Data-Protection Red Lines
- **Project & Target Estimand:** `[Exact quantity, unit, population, and contrast under investigation]`
- **Question Origin & Executor Exposure Tag:** `PRE-DATA` | `POST-DATA` ; Executor status: `COLD` | `PARTIAL` | `EXPOSED` *(note: executors sharing materials or base model family are not independent reviewers)*
- **Allowed Inputs (Read-Only):** `[Exact relative/local paths or file descriptions]`
- **Hard Prohibitions:**
  - Read raw data strictly read-only; never overwrite, filter in place, or delete original files.
  - Do **not** open or inspect held-out validation partitions `[specify partition/years/sites if applicable]`.
  - Do **not** transmit raw rows, sensitive coordinates, or unpublished text to external network APIs.
  - Report actual errors, missing columns, failed checks, or **`cannot determine from supplied files`** verbatim—never silently drop groups or adjust cutoffs until `p < 0.05`.

## 2. Neutral Factual Tasks (Include ONLY Decision-Changing Items: `1..K`)

### Task 1: Asset, Unit, and Effective-Replication Audit
- Inspect `[files]` (optionally run `python -B scripts/profile_tabular_data.py <table_path> [--group-col <unit>]`).
- Report exact row counts, missingness by `[treatment/region/period]`, explicit formulas or derived-column identities, sentinel codes (`-9999`), and the count of **independent assignment/observation units** versus repeated subsamples or shared grid cells.

### Task `[2..K as needed]`: Prior-Result Verification / Competing-Hypothesis Contrast
- **Exact Mathematical Definition:** `[Write explicit equation, denominator, equivalent-mass adjustment, or within-between decomposition: y_ig = a + b_W(x_ig - mean_g(x)) + b_B mean_g(x) + u_g + e_ig]`
- **Competing Predictions Being Separated:** `[Neutral statement: Explanation A predicts sign/slope X in stratum S; Explanation B / Baseline C predicts Y; seek strongest contrary evidence as actively as supporting evidence]`
- **Required Controls & Statistical Restrictions:**
  - Positive, negative, or random-permutation null control: `[specify]`
  - Estimand-preserving restriction: `[e.g., identical non-missing sample across specifications]`

## 3. Stop Conditions (Pause Immediately Instead of Improvising)
- Stop and report **`cannot determine`** if: (a) required identifying column `[name]` is absent or invariant within groups; (b) effective independent unit count after valid filtering falls below `[N_min]`; or (c) pre-check reveals exact algebraic circularity between response and predictor.

## 4. Required Return Bundle (Compact & Verifiable)
1. **Verified Asset Table:** File dimensions, units, missingness pattern, effective independent `n`, and any `UNAVAILABLE` or `cannot determine` items.
2. **Complete `looks_taken` Ledger (Mandatory):** Every outcome variable, subgroup slice, exclusion rule, and model specification inspected during this run—including checks that yielded null or messy results.
3. **Exact Numerical Outputs:** Point estimates, uncertainty intervals, natural-unit effect sizes, and control outcomes across identical samples (separating *prior draft numbers*, *independent recalculations*, and *unverifiable items*).
4. **Contrary Evidence & Structural Limits:** Strongest observation contradicting the focal hypothesis, plus any subgroup reversal, boundary saturation, or non-identifiability encountered.
