# 11 Multi-Source Synthesis, Global Change, and Meta-Analysis

Load this module when discovery combines compiled trait/survey databases, multi-driver global-change comparisons, historical/museum baselines, macroecological gradients, or quantitative meta-analyses.

## 1. Cross-Database Construct Equivalence Before Statistical Pooling

Compiled datasets frequently merge columns bearing the same ecological label ("abundance," "calcification," "nutrient limitation," "decomposition") collected under incompatible physical definitions:

- **Why standardization and relativization fail:** Dividing by site totals or z-scoring removes linear unit scaling, **not** nonlinear allometric, depth, or geometric differences. Colony count, planar cover, and skeletal mass growth rank branching and massive reef organisms in opposite orders; fixed-depth cores versus equivalent-mass soil horizons respond oppositely under compaction; potential lab bioassays do not scale linearly with in situ rates across temperature regimes.
- **Discovery move:** Before pooling, stratify by measurement metric and protocol. If effect direction or taxonomic ranking flips across metrics, turn that construct divergence into an explicit, testable discovery explaining why prior syntheses disagreed, rather than hiding it under a random intercept.

## 2. Decomposing Guild, Global, and Database Claims (Principle 2)

Broad macroecological claims ("calcifying guild X," "tropical watersheds," "global drylands") often rest on concentrated leverage:

1. **Lineage and geographic concentration:** Partition broad functional-group slopes across phylogenetic clades, dominant genera, and biogeographic realms. Test whether an apparent universal guild rule sits inside one speciose lineage while independent origins of the trait show near-zero slopes.
2. **Database overlap and environmental coverage:** Compiled networks often share underlying plots under shifted coordinates or taxonomic synonyms and oversample accessible temperate reserves. Deduplicate by physical site-year and compare sampled joint environmental space against the target domain.
3. **Imputation circularity:** Never use traits imputed via phylogeny, taxonomy, or climate to "discover" phylogenetic signal or trait-climate coordination (`Artifact`). Restrict discovery tests to directly measured records and check whether missingness correlates with rare or extreme life histories.

## 3. Multi-Driver Global-Change Contrasts

When synthesizing or designing multi-factor global-change studies (for example, warming $\times$ drought $\times$ nutrient enrichment):

- **Specify the interaction null explicitly:** Independent survival probabilities or growth multipliers act multiplicatively (`log`-additive), whereas independent flux additions act additively. Declaring "synergism" or "antagonism" without justifying additive, multiplicative, or dominance nulls creates scale-dependent artifacts (`references/04-scale-composition-heterogeneity.md`).
- **Collinear drivers and step-vs-gradual transients:** Across natural gradients, warming, aridity, and nitrogen deposition strongly co-vary; conversely, abrupt experimental step changes trigger transient microbial or stomatal shock absent under gradual decadal trends. Disagreement between spatial gradients, step experiments, and long-term time series is a prime discovery seam for acclimation and demographic turnover timescales.

## 4. Meta-Analysis Heterogeneity, Biases, and Historical Baselines

- **Non-independence:** Multiple treatments sharing one control group, repeated time points, or multiple species in one mesocosm share errors; model study-level covariance explicitly so high-replicate labs do not dominate precision.
- **Mechanistic moderators vs. asymmetry:** Structured between-study heterogeneity (`I²`) and effect attenuation in multi-year versus short trials often reflect real biological moderators (such as progressive nutrient limitation, root pot-binding, or thermal acclimation)—test these moderators before assuming bias. Small-study funnel asymmetry is **compatible with, not proof of**, publication bias (true heterogeneity or scale-dependent effect metrics can mimic asymmetry).
- **Historical/archive baselines:** Museum specimens, herbarium sheets, and surviving undisturbed sites reflect non-random collection effort and habitat refugia; model collection effort explicitly or bound conclusions across plausible baseline selection scenarios.
