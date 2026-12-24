# Synthetic Ecological Discovery and Restraint Archetypes (Case Bank)

All scenarios and numbers below are **independent synthetic archetypes** constructed solely to illustrate how scientific discovery judgments shift when a **single load-bearing condition changes**—and when a sound study should be left alone (`KEEP`). Never paste these scenarios into user reports as boilerplate, and never add unpublished or holdout-validation projects here.

## Case 1: Factorial Manipulative Experiment — Restraint (`KEEP`) vs. Single-Unit Confounding
- **Base scenario**: A 10-year `2 × 2` factorial experiment crossing NPK fertilization with understory lamp light supplementation across 8 independent meadow blocks (32 hydrologically isolated plots) measures light interception, biomass, and plant richness to test competitive light exclusion.
- **Judgment (`KEEP`)**: Question, construct, independent experimental unit (`n = 8` blocks), and orthogonal mechanism wedge (nutrient addition with vs. without light rescue) align cleanly. Output `KEEP` without inventing a contrarian reframing.
- **Single-condition flip**: *Change "8 independent meadow blocks (32 hydrologically isolated plots)" to "32 sub-quadrats nested inside 1 treated meadow area and 1 untreated meadow area 2 km apart."*
- **Flipped judgment (`REVISE` under Existing-Study Gate)**: Treatment and location are confounded (`n = 1` per level), so the causal fertilization claim is unidentifiable; revise scope to a descriptive two-meadow contrast or add replicated blocks before claiming treatment causation.

## Case 2: Microbial Relative Abundance Shift — Compositional Ambiguity vs. Spike-In Absolute Load
- **Base scenario**: 16S rRNA amplicon sequencing of rhizosphere soil under experimental warming shows Acidobacteria relative read proportion dropping from 28% to 14% (proportions summing to 1.0), prompting a draft claim of "warming-induced Acidobacteria decline."
- **Judgment (`Currently Inseparable`)**: Compositional closure (`Derived observation`) makes true Acidobacteria mortality mathematically inseparable from an Actinobacteria bloom that doubles total bacterial load while Acidobacteria density stays constant.
- **Single-condition flip**: *Add one measurement column: "Internal cellular spike-in standards were co-sequenced in every tube to calibrate reads per gram dry soil."*
- **Flipped judgment (`Ready to Advance`)**: Absolute taxon cell-density change becomes identifiable; test absolute Acidobacteria decline against asymmetric fast-grower expansion.

## Case 3: Agricultural Drainage Nitrogen Management — Unmonitored Export vs. Multi-Pathway Partitioning
- **Base scenario**: Subsurface controlled-drainage weirs across 12 paired tile-drained oat fields reduce tile-outlet nitrate export by 38%, prompting a draft claim of a 38% reduction in environmental reactive nitrogen loss.
- **Judgment (`TENSION` — Pathway Displacement Risk)**: Raising the water table creates anoxic vadose zones that can shift nitrate from tile outlets into nitrous oxide (`N2O`), dinitrogen (`N2`), or deep seepage below the tile plane.
- **Single-condition flip**: *Add: "Automated chamber N2O fluxes, water-flux-weighted deep piezometer nitrate export, and grain N harvest were co-measured across all 12 field pairs."*
- **Flipped judgment (`QUESTION` — Partial Pathway Partitioning)**: Displacement into greenhouse `N2O`, deep nitrate seepage, and crop harvest becomes directly testable, while unmeasured `N2` gas and soil organic N storage changes are explicitly bounded in the remaining budget residual.

## Case 4: Whole-Lake Small-N Manipulation — Uncontrolled Interannual Drift vs. Paired Reference Lakes
- **Base scenario**: Dissolved iron is added in Year 5 to `n = 2` boreal headwater lakes monitored over 4 pre-treatment and 3 post-treatment years with daily inflow discharge and sediment Fe:OC traps, showing a 25% post-treatment drop in summer dissolved organic carbon (DOC).
- **Judgment (`Currently Unidentifiable`)**: Without unmanipulated reference lakes in the same climate basin, regional dry summers in Years 5–7 can reduce terrestrial DOC flushing and Fe:OC export simultaneously.
- **Single-condition flip**: *Add one design element: "Three unmanipulated hydrologically matched reference lakes in the same basin were monitored on the identical 7-year schedule."*
- **Flipped judgment (`Ready to Advance` — High-Value Small-N BACI Study)**: Small lake count (`2` treated + `3` reference) achieves strong mechanistic identification by separating iron coagulation from regional hydroclimatic drift.

## Case 5: Alpine Cushion-Plant Resurvey — Unmarked Transects vs. Tagged Individual Demography
- **Base scenario**: Re-surveying 45 unmarked alpine ridge transects after 30 years shows community-mean specific leaf area (SLA) decreased by 18%, which the investigator attributes to individual phenotypic acclimation.
- **Judgment (`Currently Inseparable`)**: Unmarked community pools cannot separate within-individual leaf plasticity from selective mortality of high-SLA snowbed species (`Real Phenomenon — Re-attributed Level/Mechanism` candidate).
- **Single-condition flip**: *Change "45 unmarked alpine ridge transects" to "45 alpine ridge transects containing 1,200 permanently tagged perennial individuals censused for survival, recruitment, and individual SLA."*
- **Flipped judgment (`Ready to Advance`)**: Fox/Price decomposition directly separates within-survivor plasticity, abundance reordering, selective mortality, and recruitment on the same transects.

## Case 6: Lake Bifurcation Early Warning — Timescale Axiom Violation vs. High-Frequency Resolution
- **Base scenario**: Researchers apply dynamical-systems "critical slowing down" (rising lag-1 autocorrelation) to annual August chlorophyll-a grab samples over 22 years in a shallow lake to claim imminent eutrophication tipping.
- **Judgment (`Recommend Stopping` / Axiom Failure)**: Phytoplankton turnover and flushing timescales (days to weeks) are far shorter than the 1-year sampling interval, violating the perturbation-recovery sampling axiom; annual autocorrelation reflects multi-year weather persistence.
- **Single-condition flip**: *Change "annual August chlorophyll-a grab samples" to "15-minute buoy chlorophyll fluorescence paired with daily meteorological and flushing records."*
- **Flipped judgment (`High-Risk / High-Reward`)**: Sampling resolution now resolves recovery rates faster than external loading drift; test whether autocorrelation rises after controlling for weather persistence.

## Case 7: Satellite Productivity Regression — Built-In VPD Circularity vs. Independent Biometric NPP
- **Base scenario**: A semiarid study regresses a satellite gross primary productivity product (`GPP_prod`, whose algorithm computes carbon uptake using gridded vapor pressure deficit `VPD_grid` via a built-in lookup) against `VPD_grid` and claims strong atmospheric drought limitation (`R² = 0.71`).
- **Judgment (`Artifact` — Upstream Circularity)**: The regression largely recovers the product's deterministic VPD penalty function rather than an independent biological response.
- **Single-condition flip**: *Replace `GPP_prod` with "annual stem-increment and litterfall biometric net primary production measured across 34 independent woodland plots."*
- **Flipped judgment (`Ready to Advance`)**: Response and meteorological driver now come from independent error sources; test VPD versus deep soil-moisture limitation across strata or rainfall pulses that decouple VPD from soil moisture.

## Case 8: Informative Null Discovery — Wide Confidence Interval vs. High-Precision Equivalence Bound
- **Base scenario**: A randomized foliar endophyte-alkaloid trial (`n = 4` blocks, verified leaf alkaloid concentrations, positive-control alkaloid-spiked leaves halving caterpillar feeding in bioassays) finds zero field herbivory difference (`p = 0.68`, 95% CI `-42%` to `+48%`) and claims the endophyte is ineffective in the wild.
- **Judgment (`Needs Supplemental Data` — Uninformative Precision)**: Despite a working positive control, the 95% CI admits a massive 40% reduction (`test_status: UNAVAILABLE` precision).
- **Single-condition flip**: *Change "`n = 4` blocks... 95% CI `-42%` to `+48%`" to "`n = 32` blocks... 95% CI `-1.8%` to `+2.1%` against a pre-specified 10% ecologically meaningful threshold."*
- **Flipped judgment (`Ready to Advance` as High-Value Informative Null)**: Positive control proves assay sensitivity while narrow equivalence bounds refute the textbook defensive-mutualism hypothesis under natural predator pressure.

## Case 9: Multi-Project Portfolio — Shared Power-Law Math vs. Tracer-Verified Trophic Subsidy
- **Base scenario**: An Entry F portfolio review proposes merging Project 1 (power-law decay of riparian swallow density away from rivers) and Project 2 (power-law size distribution of desert gravel clasts) into one "universal ecological power-law" paper.
- **Judgment (`Shared Mathematical Form Only` — Do Not Merge)**: Similar exponents arise from unrelated foraging and physical weathering processes; merging creates an unfalsifiable analogy.
- **Single-condition flip**: *Replace Project 2 with "aquatic insect emergence trap fluxes and nestling delta-15N/13C diet-isotope proportions measured along the exact river-to-upland transects of Project 1."*
- **Flipped judgment (`Shared Ecological Mechanism` — Integrate)**: Conserved isotopic tracers directly link aquatic emergence flux to avian consumer density across the boundary.
