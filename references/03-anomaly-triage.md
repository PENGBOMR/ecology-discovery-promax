# 03 Anomaly Triage

Load this module when something looks odd and the open decision is whether it reflects the instrument, a known process at another level, or something not yet explained. It is the primary module for Entry C.

## Step 0: State the Expectation First

A pattern is anomalous only relative to an expectation. Before explaining it, write:

1. **Expectation**: direction, size, shape or timing that was anticipated.
2. **Source**: theory, prior data, a cited study with reading depth, or field experience.
3. **Departure**: how far the observation lies from the expectation, in ecological units and relative to measurement uncertainty.
4. **Provenance**: how the pattern was found, how many comparisons were inspected, and the resulting `looks_taken`.

If no expectation existed before the result was seen, call it an *unexplained pattern* and tag the resulting question `POST-DATA`. Do not write an expectation backward to sharpen the surprise. If the source is only a vague impression, check it first, because the expectation may be what is wrong.

## Step 1: Plot Against Both Coordinate Systems

| Artificial coordinates | Natural coordinates |
|---|---|
| Sensor ID, calibration date | Temperature, moisture, light |
| Firmware or pipeline version | Phenology, season, time since rain |
| Observer or taxonomist | Topography, soil, water depth |
| Flight swath, view angle | Disturbance type and history |
| Laboratory batch, sequencing run | Community composition, dominant species |
| File seam, merge boundary | Population density, age structure |
| QC flag, imputation flag | Resource supply, trophic structure |

Ask where the pattern begins, ends and changes sign:

- **Follows an artificial boundary and crosses natural ones**: suspect measurement.
- **Follows a natural gradient within each sensor, batch or observer**: an artifact becomes less likely, though not impossible.
- **Follows both because they coincide**: the data cannot separate them.

### When the two coincide

A storm scours a stream, and the damaged dissolved-oxygen logger is replaced the same day. Night-time oxygen minima then shift. Storm effect and instrument effect share one date, so the shift is `Currently Inseparable` from this series alone. More post-storm data will describe the shift more precisely without assigning its cause. Useful separators are an undamaged sensor that experienced the storm, a replaced sensor at a site the storm missed, a side-by-side run of the old and new instruments, or a co-varying quantity recorded by a separate instrument.

## Step 2: Ordered Low-Cost Sieve

Work from cheap and common to costly and rare. Stop when an explanation accounts for the direction, magnitude and location of the pattern. A cause that could explain it is not yet a cause shown to do so.

### 2.1 Units, joins and time

- Unit mismatch, decimal shift, dry versus wet mass, element versus compound mass
- Duplicate or dropped keys after a join; repeated site codes
- Time zone, daylight saving, interval-start versus interval-end stamps, misparsed dates, or missing-value codes read as numbers

**Check**: recompute a few records by hand from the raw source.

### 2.2 Sensor, protocol, observer, detection and apparatus

- Drift, saturation, fouling, detection limits or a recalibration step
- Changes in protocol, plot size, season, effort, observer or taxonomist, including later taxonomic revisions
- Detection that varies with the driver, such as birds heard less near a loud stream
- Apparatus effects, such as a chamber that warms the air or a cage that shades the plot

**Check**: compare overlapping instruments, blanks, blind recounts and unaffected periods.

### 2.3 Algebra and selection arithmetic

| Structure | What it creates without any ecology |
|---|---|
| Algebraic identity | A term regressed on its own component |
| Shared denominator | Correlation between A/C and B/C driven by C |
| Shared numerator or product | Correlation between A×B and A |
| Compositional closure | Constant-sum closure constrains covariance sums ($\sum_{j\neq i}\mathrm{Cov}(X_i,X_j)=-\mathrm{Var}(X_i)$): two nonconstant complementary parts correlate at $-1$, whereas with $\ge 3$ parts individual pairwise correlations may have either sign; evaluate against an appropriate compositional null or independent absolute measurements |
| Change against baseline | Slope of $(Y-X)$ on $X$ equals $\mathrm{Cov}(X,Y)/\mathrm{Var}(X)-1$ ($r\approx -0.71$ for independent equal-variance draws): baseline measurement noise or $\mathrm{Cov}(X,Y)<\mathrm{Var}(X)$ creates a negative slope without regulation, though sufficiently larger variance in $Y$ with strong positive correlation can leave the observed slope positive |
| Regression to the mean | Units chosen for extreme values move toward the average on resampling |

**Check**: work through the formula, then permute or simulate the raw components with no biological link and apply the same calculation. Compare the observed pattern with that baseline, not with zero. For change against baseline, simulate a shared true value plus realistic error in X and Y; permuting them would erase their real correlation.

### 2.4 Range, truncation, survival and repeated looks

- **Range restriction**: a relationship weakens because the driver varied little
- **Variance restriction**: a mean shift is mistaken for a change in sensitivity, or vice versa
- **Conditional QC truncation**: a filter tied to conditions removes calm nights, cloudy pixels or high values
- **Survivor bias**: only living trees, persisting populations or continuing sites are measured
- **Multiple looks**: the striking subgroup was one of many inspected

**Check**: map what was removed, compare retained and rejected records, and list every comparison made, not only the one that stood out.

### 2.5 Known ecological mechanisms

- Composition: species turnover, sorting, changing dominance, selective mortality, dispersal, avoidance, or shifts in age, size or sex structure
- Dynamics: phenological mismatch with the sampling date, lags, legacies, density dependence, thresholds or alternate limiting resources

These processes are real. Finding one often moves the question to another level and does not dismiss it. Use [04-scale-composition-heterogeneity.md](04-scale-composition-heterogeneity.md) to partition the contributions.

### 2.6 Unexplained residual

Only what remains after 2.1–2.5 deserves a new mechanism, and it is still `HYPOTHESIZED` + `UNTESTED`. State its size after known contributions are removed. If the known processes were not measured, the residual is undefined, not large.

## Step 3: Assign One of Three Outcomes

| Outcome | Assign when | Next step |
|---|---|---|
| `Artifact` | Measurement, QC truncation, unit or formula error, shared denominator, compositional-closure distortion (versus a compositional null or absolute load) or a shared upstream product reproduces the pattern | Correct it, re-examine dependent results, and record the cause |
| `Real Phenomenon — Re-attributed Level/Mechanism` | The pattern is real but arises at a different level or from a different process than first supposed | Rewrite the question at the correct level and build rivals there |
| `Currently Inseparable` | Artificial and natural coordinates coincide, or a needed variable such as bulk density or absolute abundance is missing | Name the smallest observation that would separate them |

A pattern that passes every sieve level is not a fourth outcome. Report it as a real phenomenon whose mechanism is unassigned, and carry it into hypothesis building.

### Illustration

After a dry year, mean leaf thickness in a grassland rises by 20%.

- **All plots were measured with a new gauge that reads high by about 20%**: `Artifact`.
- **Species present in both years kept the same thickness, but thin-leaved species disappeared**: `Real Phenomenon — Re-attributed Level/Mechanism`. The community mean changed by selective loss. The acclimation claim fails, and the question becomes why thin-leaved species were lost.
- **Only pooled leaves were archived, without species identity**: `Currently Inseparable`. Re-measuring labelled specimens could resolve it.

## Step 4: Before Claiming a Novel Process

Require all four:

1. **Independent error source.** The pattern recurs where the original artifact could not operate: another instrument, laboratory, observer team or independently collected dataset. More rows from the same instrument do not count.
2. **A failed ordinary account.** Known mechanisms were tested with adequate data, not merely judged unlikely.
3. **A new prediction.** The proposed process forecasts something not used to devise it.
4. **Honest origin.** The question is `POST-DATA`. Its founding dataset can refute it but cannot confirm it.

Two satellite products built on the same reflectance record, or two reanalyses assimilating the same stations, supply one error source for their shared component.

## Discipline in Both Directions

- **Do not explain away too soon.** "Probably sensor drift" is also a hypothesis. It should predict drift direction, timing and affected units.
- **Do not promote too soon.** Elegance does not count as evidence.
- **Do not delete outliers to restore the expected pattern.** Keep them flagged with a reason that was fixed independently of their effect on the result.
- **Do not chase every oddity.** Pursue an anomaly when its explanation would change a decision or a belief. Otherwise log it and continue.

For surviving patterns, build rivals with [06-hypotheses-and-falsification.md](06-hypotheses-and-falsification.md).
