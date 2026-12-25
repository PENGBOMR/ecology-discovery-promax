# 10 Process-Based, Biophysical, and Earth-System Models as Discovery Tools

Load this module when working with mechanistic ecosystem models, land-surface models (LSMs), dynamic global vegetation models (DGVMs), hydrological/biogeochemical budgets, or differentiable physics-informed hybrid models.

## 1. Conservation Residuals as Pointers to Missing Processes

Mechanistic models encode explicit mass (carbon, nitrogen, phosphorus, water), momentum, and energy balances. Rather than treating budget non-closure or structural residuals as nuisances to tune away:

- **Propagate observation error first, then interrogate the residual:** Measurement error and systematic instrument bias (for example, precipitation undercatch in wind, stream-gauge rating curve extrapolation, or chamber collar leakage) create apparent budget non-closure without any missing biology. Only when `|Input - Output - Delta_Measured_Pool|` exceeds **propagated component uncertainty and known instrumental bias**—and covaries systematically with hydrological events, snowmelt pulses, or water-table shifts—does the residual point toward **unmeasured transient storage** (vadose-zone solute lag, fractured-bedrock water storage) or **unmonitored export pathways**.
- **Check physical bounds before parameter fitting:** Verify thermodynamic, stoichiometric, and hydraulic limits (for example, available radiant energy, diffusion limits, microbial carbon-use efficiency bounds, soil porosity). Any empirical or modeled estimate exceeding physical supply exposes either a unit/measurement error or an unaccounted external subsidy.

## 2. "Right Mean, Wrong Conditional Response" Diagnostics

A complex ecosystem model frequently reproduces annual totals or multi-site averages (`R² > 0.8`) while misrepresenting the underlying mechanism:

1. **Compensating component biases:** Because net fluxes combine opposing terms (for example, `NEE = R_eco - GPP`, or `Delta_N = Inputs - Leaching - Gaseous_Loss - Harvest`), **equal, same-signed biases** in `GPP` and `R_eco` (for example, both overestimated by `+200 g C m⁻² yr⁻¹`) cancel in `NEE = R_eco - GPP`. Decompose evaluation by individual component fluxes, pool residence times, and isotopic/stoichiometric ratios.
2. **Regime-stratified failure:** Partition model residuals across contrasting physical regimes (rising vs. falling storm hydrographs, snow-covered vs. snow-free seasons, oxic vs. anoxic sediment phases, drought onset vs. rewetting pulses). A model that matches pooled means but reverses conditional slope or misses hysteresis within specific regimes rules out a constant additive offset and provides **diagnostic evidence requiring targeted separation of regime-dependent forcing error, parameter values, observation definitions, and structural equations** (Section 3).
3. **Historical fit without perturbation validity:** Fitting historical seasonal cycles (dominated by solar radiation or discharge seasonality) does not validate sensitivity to CO₂ enrichment, nutrient addition, or extreme droughts. Test models against step-change manipulations, natural perturbations, or partial response derivatives conditioned on co-varying drivers.

## 3. Separating Structural Failure, Parameter Equifinality, and Forcing Error

Before proposing a "new model module," diagnose *why* predictions fail:

| Failure Source | Diagnostic Signature | Discovery / Verification Move |
|---|---|---|
| **External forcing error** | Model residuals disappear when driven by local gauge/station observations or measured substrate properties instead of coarse gridded forcing | Quantify how forcing bias distorts regional budgets; do not add biological parameters to absorb forcing error |
| **Parameter equifinality** | Distinct parameter combinations yield identical net output (`UNIDENTIFIABLE` internally) | Identify orthogonal auxiliary observations (tracer breakthrough, radiocarbon age, pool ratios) that break parameter correlation |
| **Initial state / spin-up drift** | Steady-state initialization ignores disturbance history or demographic aggradation, creating phantom sinks/sources | Formulate a disequilibrium-initialization hypothesis testable across documented disturbance-age strata |
| **Model structural error** | Residuals exceed measurement uncertainty under local forcing across all feasible parameter values in a specific regime | Propose the **smallest physically grounded process modification** and verify that it predicts an *independent* uncalibrated variable |

## 4. Parsimony Rule for Model-Based Discovery

Adding free parameters that improve in-sample fit on the calibrated target is curve-fitting, not discovery. A proposed mechanistic revision earns scientific standing only when it either (a) explains two previously contradictory patterns **without adding unidentifiable degrees of freedom**, or (b) generates a risky, out-of-sample prediction on an **independent state variable, timescale, or experimental perturbation** that the baseline model forbids.
