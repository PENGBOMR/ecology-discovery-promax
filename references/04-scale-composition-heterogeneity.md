# 04 Scale Transformation, Compositional Turnover, and Heterogeneity

Load this module when a discovery question spans spatial or temporal scales, aggregates nonlinear responses, decomposes community/ecosystem change into individual versus compositional shifts, or claims context-dependent ("it depends") ecological laws.

## 1. Scale Transitions and Nonlinear Aggregation

Laws established at leaf, individual, or plot grain rarely transfer unchanged to stand, catchment, or continental extent:

- **Grain versus extent:** Increasing spatial grain averages over local variance and microrefugia; expanding spatial extent adds macroclimatic, edaphic, and biogeographic turnover. State which changed.
- **Jensen's inequality ($E[f(X)] \ge f(E[X])$ for convex $f$ and $E[f(X)] \le f(E[X])$ for concave $f$, with equality when $f$ is affine or $X$ is constant):** Whenever a biological rate $f(X)$ is strictly convex or strictly concave over the support of a non-constant $X$ (for example, exponential temperature respiration or saturating light-photosynthesis; note that inflecting nonlinear curves such as $x^3$ under symmetric variation can cancel accidentally), applying $f$ to time-averaged or grid-averaged $X$ introduces systematic aggregation bias; for smooth $f$ and modest variance, this bias scales approximately with `0.5 * f''(mean(X)) * Var(X)` (while sharp step thresholds require integrating over the full sub-grid distribution). Temporal or spatial lumping can create apparent parameter shifts across seasons or resolutions even when the local physiological curve is invariant.
- **Grouping and Simpson reversals:** Aggregating across habitat zones, lake strata, age cohorts, or hydrological flow regimes can invert the sign of a slope when within-group and between-group covariances oppose each other:
  `Cov_total(X, Y) = E_g[Cov_within(X, Y | g)] + Cov_between(E[X | g], E[Y | g])`
  Treat a sign flip between pooled and stratified analyses as a high-leverage structural clue: identify which physical or ecological variable governs the between-group gradient rather than reporting only the pooled slope.

## 2. Compositional Turnover and Selective Filtering Are Real Processes, Not Noise

Aggregate community or ecosystem properties (mean body size, community-weighted traits, reef calcification rate, fishery trophic index) change through distinct demographic and physiological pathways. Define the partition at the **actual tracked biological resolution** using normalized relative abundances $p$ ($\sum_{i\in P\cup L} p_{i0}=1$, $\sum_{i\in P\cup G} p_{i1}=1$), trait values $z$, persisting taxa $P$, gained taxa $G$, and lost taxa $L$. Using endpoint midpoints $\bar p_i=(p_{i0}+p_{i1})/2$ and $\bar z_i=(z_{i0}+z_{i1})/2$, one exact accounting identity is:

$$\Delta\bar z = \sum_{i\in P}\bar p_i\Delta z_i + \sum_{i\in P}\bar z_i\Delta p_i + \sum_{i\in G}p_{i1}z_{i1} - \sum_{i\in L}p_{i0}z_{i0}$$

- **Within-taxon mean change is not automatically individual plasticity:** The first term ($\sum_{i\in P}\bar p_i\Delta z_i$) measures **within-taxon mean change**. If selective mortality within a persisting species kills small individuals while surviving individuals never change their trait, $\Delta z_i > 0$ even though individual phenotypic plasticity is zero. Attributing within-group change to **individual plasticity** requires decomposing across **repeatedly tracked individual identities** alongside controls for ontogeny/aging, cohort structure, and measurement drift. State the chosen reference/centering convention explicitly, because separating gains, losses, and abundance reweighting depends on the reference mean (e.g., midpoint identity vs. baseline-centered Fox/Price partition).

- **Do not misclassify turnover as a data artifact:** If marine heatwaves kill thermally sensitive branching corals while surviving massive corals show zero internal growth-rate acclimation, reef-mean thermal tolerance rises entirely via species-loss selection. That is **demographic filtering**—a real ecological mechanism (`Real Phenomenon — Re-attributed Level/Mechanism`), not an error to discard.
- **Discovery opportunity:** Whenever an aggregate shift is observed, test whether it arises from internal physiological adjustment, abundance reordering among survivors, or non-random species loss/colonization. Misattributing demographic selection to individual acclimation predicts the wrong recovery timescale and wrong model parameterization.
- **Survivorship bias in baselines:** Contemporary surviving populations (for example, unbleached deep-reef refugia or unharvested offshore fish stocks) often occupy atypical microenvironments. Comparing impacted units directly against non-random survivors confounds impact with baseline habitat differences unless paired pre-event records or explicit selection models anchor the contrast.

## 3. Ruling Out Four Fake Conditionalities Before Claiming Context Dependence

Ecological relationships often appear to vary across regions, clades, or periods. Before proposing a context-dependent mechanism, screen out four common illusions:

1. **Driver range restriction:** Region B may show no slope simply because the driver varies over 1 °C instead of 12 °C, or sits entirely on a saturated plateau. Compare slopes over matched driver intervals and report variance support.
2. **Unequal precision ("significant vs. non-significant"):** Observing `p = 0.01` in Group A (`n = 400`) and `p = 0.24` in Group B (`n = 28`) does not establish heterogeneity. Estimate the interaction contrast `beta_A - beta_B` and its uncertainty directly.
3. **Scale-of-measurement interaction:** Positive effects of two factors on a multiplicative outcome produce a statistical product term on the raw additive scale while remaining purely additive on the log scale. Specify which scale corresponds to the biological null model of independence.
4. **Cross-subset construct or detection shift:** Apparent biome differences in diversity, nutrient stocks, or thermal sensitivity often track changes in sampling plot size, sampling depth, detection probability, or database measurement protocol rather than biology.

## 4. Turning True Heterogeneity and Generality into Testable Science

- **"Context-dependent" is a problem statement, not an answer:** Promote heterogeneity to a `TENSION` or `QUESTION` only when you name a measurable moderating variable `M`, explain the mechanism by which `M` shifts the balance of competing processes, and predict *where* (including out-of-sample) the slope weakens, saturates, or changes sign.
- **Four valid forms of ecological generality:**
  1. Universal mass, energy, stoichiometric, or geometric **bounds** constraining feasible trajectories;
  2. **Dimensionless regime ratios** (for example, water-to-energy supply ratio, reaction-to-transport Damköhler number, supply-to-demand ratio) that collapse divergent local curves onto a shared switching surface;
  3. **Predictable structural bias** in a standard observation protocol, upscaling workflow, or process-model equation across systems satisfying an explicit condition;
  4. **Independent cross-clade and cross-biome replication** using unshared error sources.
- Conversely, a rigorous single-site study that establishes a clean counterexample to an assumed universal law achieves broad theoretical generality without global data coverage.
