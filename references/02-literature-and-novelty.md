# 02 Literature, Frontier Mapping, and Substantive Novelty

Load this module when evaluating whether a question is genuinely unsolved, mapping competing empirical findings, or judging whether a proposed study offers substantive scientific novelty rather than surface packaging. State which decision this check could change before searching.

## 1. Multi-Register Search Without Unpublished Leakage

Ecological discoveries frequently exist under older or adjacent-discipline names (for example, forestry yield tables, limnological residence-time models, or agronomy mass balances). Before declaring a knowledge gap:

1. **Translate the core phenomenon into three search registers:**
   - Current subfield terminology;
   - Historical or adjacent-discipline terminology (hydrology, soil physics, forestry, oceanography, agronomy, epidemiology);
   - Theory-neutral phenomenon wording (variables, direction, and condition without buzzwords).
2. **Search in three directions explicitly:** studies supporting the focal mechanism, studies reporting opposite or null results, and studies that may already have answered the exact estimand. No hard publication-year cutoff applies: prioritize recent advances while checking classic manipulative or theoretical work.
3. **Read primary sources, methods, and supplements** rather than relying on review-paper summaries, which often drop boundary assumptions and measurement definitions.
4. **Confidentiality and query hygiene (hard rule):** Use generic ecological and physical terms only. Never paste unpublished manuscript titles, verbatim draft sentences, distinctive unpublished numbers, sensitive/endangered-species coordinates, or identifying site-plus-author combinations into public search engines or unauthorized external tools.

## 2. Reading-Depth Provenance and Honesty Under Limited Access

Tag every external reference used in novelty or gap judgments with its actual verification depth:

| Depth Tag | Meaning | Permitted Use in Discovery Decisions |
|---|---|---|
| `FULL-TEXT` | Primary article (including Methods/estimand) opened and verified | May ground `Recommend Stopping` for duplication, gap claims, or mechanism comparisons |
| `ABSTRACT` | Only title and abstract verified | Sufficient to flag neighbor work requiring full-text check; **cannot** justify `Recommend Stopping` alone |
| `RECORD-ONLY` | Bibliographic metadata/DOI seen without abstract or text | Contextual lead only; estimand and protocol remain unknown |
| `MEMORY` | Recalled from model training without live verification | Must be labeled unverified; never invent DOIs, authors, years, or numbers |

- If external search is unavailable, explicitly mark Originality `UNVERIFIED` (do **not** mark it `N/A`, because missing knowledge is not Structural Inapplicability); if the optional 100-point scaffold is requested, either withhold the composite total or report the score interval spanning `Low` to `High` on Originality.
- **No named verified paper, no duplication veto:** Never recommend abandoning a direction on vague suspicion that "this area is crowded." Recommending `Recommend Stopping` for lack of novelty requires naming at least one `FULL-TEXT`-verified study that already answered the **same estimand under comparable scope**.
- Conversely, **absence of an identical paper does not prove major innovation**—many unstudied combinations are trivial, unidentifiable, or tautological.

## 3. Substantive Scientific Contributions vs. Surface Escalation

Judge novelty by what scientific bottleneck breaks or what belief must change, not by dataset scale or algorithmic trendiness.

**Recognized substantive contributions:**
- Discovering an empirical pattern excluded by prevailing theory, or establishing an informative null/counterexample with narrow uncertainty;
- Separating mechanisms previously confounded in observational or experimental designs;
- Defining predictable mechanistic boundary conditions that explain why published studies disagree;
- Showing that a widely used indicator or inventory rule diverges systematically from its target ecological construct, altering budgets or management rankings;
- Formulating a new theoretical, stoichiometric, or mathematical bound with testable predictions;
- Contributing a uniquely identifying dataset or experimental design that makes an intractable estimand identifiable.

**Non-automatic escalations (require a bottleneck justification):**
- First study in a specific country/province, or expanding a known relationship to global grids;
- First application of a machine-learning architecture, deep learning, SHAP, or structural equation modeling (SEM);
- Larger sample size, finer pixel resolution, more CMIP climate scenarios, extra remote-sensing layers, or complex multi-panel figures;
- Renaming known correlations or variability with imported jargon.

*Rescue rule:* Any item above gains high scientific value **if and only if** you state specifically which previously unidentifiable mechanism, unobserved scale transition, or critical decision threshold that new resolution, region, or method makes testable for the first time.

## 4. Three Anti-Packaging Tests

Run every claimed "novel contribution" through three quick filters before promoting a candidate to `QUESTION`:

1. **Word-Strip Test:** Strip geographic names, sample counts, pixel resolutions, algorithm acronyms, and the word "first" from the contribution sentence. Does a concrete, testable statement about how nature works (or how measurement fails) remain?
2. **Belief-Shift Test:** Complete the sentence: *"Previously, [named theory or cited studies] assumed/predicted X; if our decisive test yields Y, researchers or managers must revise Z."* If "Z" is merely "pay more attention to this factor," the contribution is under-specified.
3. **Sign-Flip Story Test:** Imagine the empirical result came out with the exact opposite sign. Could the proposed theoretical framing comfortably explain both signs **without a pre-specified moderating condition that predicts when the sign flips**? If yes, the framing is unfalsifiable narrative packaging rather than a scientific hypothesis. *(Contrast this with the `Outcome-flip test` in `references/13-reframing-triage-and-decisions.md`, which checks whether the experimental design remains informative under either sign.)*
