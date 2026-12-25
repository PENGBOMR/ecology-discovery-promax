# 09 Spatial Ecology, Remote Sensing, and Data-Driven ML Discovery

Load this module when discovery involves gridded spatial datasets, satellite/airborne remote sensing, species distribution or upscaling models, or machine-learning analyses of ecological observations.

## 1. Turning Sensor-to-Process Gaps into Scientific Questions

Remote sensing and spatial proxies measure radiative, geometric, or molecular signals—never ecological rates directly. Treat discrepancies between proxy and physical target not merely as errors, but as potential scientific discoveries:

- **Radiometric versus biological quantities:** Ocean-color chlorophyll retrieves near-surface pigment within the first optical depth while missing subsurface deep-chlorophyll maxima that dominate stratified-water primary production; optical vegetation indices saturate at high leaf area and respond to snow, background moisture, and sun-sensor geometry alongside photosynthesis; eDNA read proportions reflect shedding, hydrologic transport, PCR amplification, and compositional closure rather than absolute organism density.
- **Discovery seam:** Ask *where and why* the proxy systematically decouples from independent in situ measurements (for example, thermal stratification decoupling surface ocean color from depth-integrated carbon fixation, or benthic turf algae mimicking coral reflectance). If that divergence reverses ecological interpretations or conservation priorities, quantifying and explaining the divergence regime is itself a high-value study.

## 2. Upstream Product Circularity and Effective Spatial Information

Modern ecological syntheses routinely stack multiple gridded products that quietly share inputs:

- **Upstream dependency audit:** Before treating an association between two gridded maps (or between a gridded product and climate/bathymetry/topography) as an empirical finding, list the predictors, calibration stations, and gap-filling algorithms built into each product. Regressing a climate-driven evapotranspiration, soil, or marine productivity map back onto temperature or vapor pressure deficit recovers the upstream algorithm, not nature (`Artifact`).
- **Count independent error sources, not pixels or products:** Three gridded datasets driven by the same meteorological reanalysis or overlapping calibration stations supply **one** error source **for their shared component**, not three independent confirmations. Likewise, 20,000 survey points falling inside 45 coarse climate cells provide at most 45 cell-level contrasts for macroclimatic slopes.

## 3. Spatial Null Models, Scale Dependency, and Joint Extremes

1. **Environmentally and spatially conditioned nulls:** Two spatial layers with long-range autocorrelation (latitudinal, bathymetric, elevational, or coast-to-inland gradients) overlap far beyond pixel-wise random expectation by geometry alone. Test co-occurrence or range concordance against spatial null models that preserve spatial autocorrelation and shared environmental background.
2. **Domain-wide totals versus sub-domain mechanisms:** Verify whether satisfactory domain-wide skill (`R²`) hides systematic sign errors across distinct physical provinces (for example, upwelling shelves versus oligotrophic gyres, or windward versus rain-shadow slopes). Identifying the physical boundary variable where error changes sign yields a stronger mechanistic question than reporting pooled map accuracy.
3. **Continuous joint responses over arbitrary binarization:** Splitting continuous environmental fields at arbitrary percentile cutoffs discards covariance and tail interaction structure. Formulate hypotheses directly on continuous response surfaces or mechanistically justified physiological thresholds (such as thermal tolerance limits or anoxia thresholds).

## 4. Machine Learning as a Hypothesis Generator, Not a Causal Oracle

Machine learning cannot rescue an unidentifiable observational design, and adding SHAP, partial dependence plots, or deep architectures to known covariates is not a scientific discovery by itself. Use ML productively for discovery through four disciplined moves:

1. **Match validation splits to the scientific transfer target:** Use random splits only if the estimand is strictly within-domain interpolation across densely sampled units. If the claim concerns transfer to unsampled regions, future extremes, or novel climates, evaluate under spatial-block, site-held-out, or temporal/extreme-regime splits and compute the **Area of Applicability (AOA)** in multivariate predictor space.
2. **Mine structured out-of-fold residuals for missing mechanisms:** Coherent spatial clusters, temporal regimes, or taxonomic groups where an out-of-fold ML benchmark consistently under- or over-predicts point toward **unobserved state variables, legacy effects, or missing physical constraints** (tag resulting ideas `POST-DATA` + `HYPOTHESIZED` and test them on independent data).
3. **Benchmark calibrated process models against ML on identical splits:** When both models are calibrated/trained on the **exact same training partition** with identical inputs, a consistent out-of-sample ML advantage across held-out folds/blocks supplies **diagnostic evidence of uncaptured predictable signal** requiring further separation of forcing/input representation, observation-operator mismatch, parameter calibration/equifinality, and structural process-equation error (`references/10-process-models.md:20-29`); a discrepancy on a single split can also reflect split variance. When both fail similarly, inspect a **sample-size learning curve** first to separate data-volume noise from genuinely missing input variables.
4. **Block SHAP-to-causality leaps:** Under collinear environmental predictors, feature attributions partition predictive credit among correlated proxies according to model geometry—never causal intervention effects. Translate attribution clues into explicit competing hypotheses and test them via natural contrasts, mechanistic constraints, or manipulation.
