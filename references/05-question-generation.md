# 05 Generative Discovery Lenses and Candidate Maturity Progression

Load this module when generating new scientific questions from data, theory, anomalies, or underperforming drafts, or when existing candidates feel incremental or repetitive.

## 1. Anti-Checklist Rule: Sparse Tension-Driven Activation

Do **not** march mechanically through every lens below, and do **not** flood the researcher with ten half-baked ideas (which anchors and drowns human field intuition).

1. Start from the **single sharpest friction point** in the system (an unexplained residual, a construct gap, an unverified textbook assumption, or a field observation that felt wrong).
2. Activate **1–3 high-affinity lenses** from Section 2 plus **1 unconstrained Free-Discovery check (Lens 8)**.
3. Express at most **1–3 substantively distinct candidates** per round. Merge two candidates only when their **independent unit, target estimand, and discriminating prediction wedge** all match (`D28`); preserve distinct ecological mechanisms as separate competing hypotheses (grouped explicitly under observational equivalence if current contrasts cannot separate them).

## 2. Eight Generative Lens Clusters (Covering All 16 Discovery Dimensions)

| Lens Cluster | Core Generative Prompts |
|---|---|
| **1. Broken Expectations & Model Failures** *(theory–observation conflict, anomalies, model structural failure)* | Where does an accepted theory, null model, or process model systematically fail? Which observations were deleted as "outliers" or QC noise? Does a model get the mean right while getting conditional responses, extremes, or spatial patterns wrong? |
| **2. Construct & Proxy Divergence** *(proxy failure, hidden mathematical structure)* | Does the easy-to-measure proxy systematically diverge from the target ecological process across environments? Once shared denominators, compositional sum-to-one closure, and mass-balance identities are stripped away, what empirical signal—or budget residual—remains? |
| **3. Scale, Aggregation & Missing Subsets** *(scale transfer, composition & survivor filtering, blind spots)* | Does an individual/plot rule invert at community/regional scale? How much of an aggregate trend comes from internal plasticity versus species reordering or selective mortality? What unmeasured pool, night/winter period, or extinct/unsampled subset would flip the conclusion? |
| **4. Competing Processes & Regime Switches** *(competing mechanisms, condition dependence)* | Which opposing biological or physical processes balance each other to produce an apparent weak or zero net effect? What measurable state threshold flips the dominant process from promotion to inhibition? |
| **5. Memory, Lag & Non-Reversibility** *(temporal dependence, hysteresis, legacy)* | Is the current state insufficient to predict response because disturbance history, transient pool storage, demographic lag, or path-dependent hysteresis governs recovery? Do forward and reverse environmental trajectories separate? |
| **6. Multi-Pathway Trade-offs & Decision Leverage** *(synergies/trade-offs, real-world consequences)* | Does optimizing one ecological service or cutting one loss pathway displace flux into an unmonitored pathway (e.g., gaseous vs. leaching loss, carbon gain vs. water depletion)? Which conservation rankings, budget estimates, or management actions would reverse if a hidden bias were corrected? |
| **7. Identifiable Counterfactuals & Cross-Disciplinary Imports** *(counterfactuals, theory transfer)* | What would the pattern look like under a realistic spatial, demographic, or stochastic null where the focal mechanism is absent? Can a formal principle from physics, hydrology, thermodynamics, networks, information theory, or econometrics generate a non-obvious prediction here (subject to back-translation checks in `references/12-transfer-and-portfolio.md`)? |
| **8. Free-Discovery Wildcard (Unconstrained)** *(outside all fixed taxonomies)* | What pattern, field hunch, natural-history oddity, or theoretical connection resists every category above? Capture it directly as *"Expected X because [basis], yet saw/suspect Y"* without forcing premature formalism. |

## 3. The Core Tension Sentence

Before promoting any idea past an initial hunch, crystallize its leverage in one sentence:

> **Under condition `C`, if explanation `X` governs, we should observe `P`; if competing explanation `Y` governs, we should observe `Q`; current evidence cannot separate them because `Z`; observation/experiment `T` breaks the tie.**

If no plausible `Y` exists, the question may be tautological or settled; if no conceivable `T` exists, mark the tension `UNIDENTIFIABLE` and explain what new measurement capability would be needed.

## 4. Three-Tier Candidate Maturity Ladder

Gate analytical overhead by **intended resource commitment**, never by how bold an idea sounds. *(Read-only factual asset profiling—including delegating a neutral data-inventory check when local files are inaccessible—is permitted at any tier, provided `looks_taken` is updated.)*

| Tier | Purpose | Entry Requirement | Permitted Next Move | Forbidden Move |
|---|---|---|---|---|
| `SPARK` | Protect bold hunches, field oddities, and Lens 8 wildcards | 1-sentence prior expectation + 1-sentence anomaly/hunch; tagged `HYPOTHESIZED` | Read-only asset inventory, Step 1 paper/identity check (`references/07-identification-and-tests.md`), or human intuition dialogue | Scoring, 15-field form-filling, or claiming novelty/discovery |
| `TENSION` | Frame a genuine scientific conflict | 5 core fields (*Scientific question*, *Existing understanding*, *Scientific tension*, *Competing explanations* with $\ge 1$ serious alternative, *Scope*) | Literature depth check, anomaly triage, or Steps 1–3 checks including Step 3 Synthetic DGP Simulation to establish identifiability (`references/07-identification-and-tests.md`) | Major fieldwork, heavy modeling campaigns, or confirmatory hypothesis-testing claims |
| `QUESTION` | Commit time, data collection, or computational campaigns | All 15 elements (`templates/research-question.md`, including explicit identifiability verdict in item 10), sticky `PRE-DATA`/`POST-DATA` origin, decisive test, informative-null value, and failure conditions | Steps 3–6 tests (`references/07-identification-and-tests.md`), full hypothesis-testing `local_agent_prompt.md`, or `discovery_handoff.json` | Omitting counterevidence, hiding `POST-DATA` origin, or bypassing failure conditions |
