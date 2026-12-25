# 01 Constructs and Data Generation

Load this module when the open decision is what was measured, how the records came to exist, or what they can represent. It is the primary module for Entry A.

## Stage 1: From Concept to Claim

Write the chain before discussing results:

`Ecological concept -> Observable manifestation -> Indicator/Proxy -> Physical measurement -> Processed variable -> Estimand -> Claim`

| Link | Ask | Illustration: pollination service in an alpine meadow |
|---|---|---|
| Ecological concept | What property of nature is meant? | Contribution of insects to plant reproduction |
| Observable manifestation | What would differ if it changed? | Seeds produced with and without insect access |
| Indicator/Proxy | What stands in for it? | Flower visitation rate |
| Physical measurement | What did the instrument or observer record? | Visits seen in 10-minute watches |
| Processed variable | What was done to the record? | Visits per open flower per hour, daily mean |
| Estimand | Which contrast, in which population, over which period? | Difference in mean rate between grazed and ungrazed meadows in peak bloom |
| Claim | What will the reader conclude? | "Grazing reduces pollination" |

Here the estimand concerns visits and the claim concerns reproduction. Visitation may track seed set poorly where visitors carry little conspecific pollen or plants self-fertilize. That gap is either a defect to repair or a question worth asking.

At each arrow, ask three things:

1. What information was lost, such as identity, timing, variance, zeros or below-ground parts?
2. What assumption lets the next link stand for the previous one?
3. Could the assumption fail differently across the groups being compared? A constant error may cancel in a contrast. A treatment-dependent error will not.

### State the frame explicitly

| Item | Distinguish |
|---|---|
| Population | Target population of the claim vs population that could have entered the sample |
| Spatial scale | Extent and grain of the claim vs the area each measurement supports |
| Temporal scale | Duration and season of the process vs the interval and window observed |
| Independent unit | The smallest unit that received its own treatment assignment or its own draw from the target population |
| Lost information | What cannot be recovered from the archived variables |

If the claim's scale exceeds the support scale, name the transfer assumption. Averaging more records does not supply it.

## Constructs That Are Easily Confused

| Often treated as one | What each one is | When they diverge |
|---|---|---|
| Resistance / engineering resilience / ecological resilience / invariance | How little a disturbance displaces the system / recovery rate after displacement / disturbance absorbed before a regime shift / low variability through time | A lake in a calm decade is invariant, but its resistance is untested; a pasture may regrow quickly after light grazing yet shift state under slightly heavier grazing |
| Stem count / basal area / cover | Individuals per area / cross-sectional stem area per area / projected canopy or foliage area | Self-thinning lowers stem count while basal area rises |
| Radiometric surface temperature / aerodynamic temperature / shielded air temperature | Temperature inferred from emitted thermal radiation / effective temperature of the heat-exchange source in a bulk transfer equation / temperature of ventilated air at sensor height | Sparse, sunlit canopies with dry soil, or calm clear nights |
| Concentration / fixed-depth stock / equivalent-mass stock | Mass per mass of soil / mass per area to a set depth / mass per area in a set mass of mineral soil | Compaction or loosening changes how much soil a fixed depth contains |
| Standing stock / turnover flux | Amount present / amount passing through per time | A small microbial pool can turn over rapidly; stock equals input times mean residence time only near steady state |
| Pressure overlap / co-occurrence | Stressor layers intersect on a map / organisms meet both stressors in the same place and period | Seasonal fishing and winter storms share a grid cell but not a month |
| Co-occurrence / interaction | Joint exposure / joint effect departs from a stated null such as additivity | Two stressors coincide and act independently |
| Occupancy / abundance / detection | Presence at a site / number present / chance of recording what is present | Louder calling after rain raises records, not animals |
| Mass loss / mineralization | Material leaving a litterbag / conversion to inorganic products | Fragments fall through coarse mesh |
| Greenness / productivity | Spectral response to foliage / carbon fixed per time | Drought closes stomata before leaves lose color |

### What standardization can and cannot do

Z-scores, percentages, response ratios and relativized indices remove units. They do not make physical constructs equivalent.

- A z-score expresses distance in the sample's own standard deviations. The ranking of two "standardized effects" changes when the sampled range changes.
- A response ratio discards absolute size. Doubling a trace flux and doubling a dominant flux give the same ratio.
- Averaging standardized functions into one index imposes exchange rates among them. Report the components and justify the weights.
- Agreement between two standardized variables shows association, not that either measures the other.

Compare constructs through a conversion with physical meaning, a joint calibration, or a shared outcome that both are supposed to predict.

## Stage 2: Trace the Data-Generating Process

Ask how each row came to exist, and how a row might have failed to exist.

| Trace | Questions | Typical consequence |
|---|---|---|
| Purpose | Why were the data collected? Has that purpose changed? | Monitoring placed at problem sites overstates regional impairment |
| Site selection | Who chose sites, using what criterion? | Access, land tenure or prior interest aligns with the covariate |
| Unobserved units | Which units were extinct, dead, dry, undetected or withdrawn? | Survivors look tolerant |
| Censoring | Are values capped, below detection or not yet complete? | Substituted constants create false plateaus |
| Missingness | Is absence unrelated to the value, explained by recorded variables, or driven by the missing value itself? | Loggers fail in the storms that matter most |
| Effective covariate levels | How many distinct values does the driver take, and at what level does it vary? | 4,000 quadrats under 6 rainfall regimes hold 6 rainfall levels |
| Temporal match | Do response and driver refer to the same window and lag? | Annual climate is paired with a one-week biomass harvest |
| Spatial match | Do footprint, grid cell and plot cover the same ground? | A coarse grid value is repeated across contrasting plots |
| Processing | What was filtered, gap-filled, corrected or aggregated, and by which rule? | A quality filter removes one end of the gradient |
| Shared inputs | Do response and predictor share a measurement, model or upstream product? | Correlation is partly built in |
| Training leakage | Was a product trained on data later used to test it? | Apparent validation repeats the fit |

### Count the information honestly

- Write the number of rows, independent units, distinct driver levels and independent error sources as four separate numbers.
- Match each count to what it governs: independent units govern replication of a contrast (100 plots independently randomized across 2 treatments supply 100 units for the binary effect, whereas 2 support levels still cannot identify nonlinear curve shape); more subsamples per site refine site means without adding site-level replication or driver levels.
- Two products are not independent replication if they share a sensor, forcing dataset, training set or calibration curve.
- State which missing cases could reverse the conclusion, then ask whether any record of them exists.

## Data Status Is Relational

Assign status to a **`data–claim` pair**. One variable can hold different statuses for different claims.

| Status | Assign when, for this claim, the value is | Example pair |
|---|---|---|
| `Direct observation` | A measurement of the claimed quantity itself | Counted barnacles – barnacle density in the quadrat |
| `Derived observation` | Calculated from direct measurements by a stated formula | Biomass from diameter – plot biomass |
| `Metadata` | Context about collection rather than the phenomenon | Observer name – survey effort allocation |
| `Proxy` | A different quantity assumed to track the claimed one | Visitation rate – seed set |
| `Remote sensing estimate` | Retrieved from a radiometric or ranging signal | Satellite chlorophyll – surface phytoplankton |
| `Model output` | Produced by a statistical or mechanistic model | Simulated recharge – groundwater input |
| `Reanalysis` | A model state constrained by assimilated observations | Gridded wind – lake mixing energy |
| `Imputed value` | Filled in where a measurement is absent | Gap-filled night flux – annual respiration |
| `Assumed parameter` | Set by convention, literature or judgment | Fixed carbon fraction – carbon stock |
| `Counterfactual scenario` | A state that was not realized | Biomass "without grazing" – grazing effect |
| `Unknown` | Of undetermined origin | Undocumented column – any claim |

Satellite land-surface temperature is a `Remote sensing estimate` for a claim about surface temperature and a `Proxy` for a claim about lizard body temperature. If two statuses apply, record the one that limits the claim and note the other. `Unknown` calls for a question to the data owner, not a guess.

## Two-Axis Evidence Taxonomy

Label each load-bearing statement on both axes.

| `evidence_source`: where it comes from | `test_status`: what has happened to it |
|---|---|
| `OBSERVED`: seen in the data or field | `UNTESTED`: no check yet; the default |
| `DERIVED`: calculated from observations | `REPRODUCED`: qualify as `same-data`, `independent-data` or `independent-method` |
| `MODELLED`: output of a fitted or mechanistic model | `CONTRADICTED`: a relevant check disagreed |
| `DOCUMENTED`: stated in a source; add reading depth | `UNIDENTIFIABLE`: this design cannot settle it |
| `INFERRED`: reasoned from other statements | `UNAVAILABLE`: needed evidence could not be obtained |
| `HYPOTHESIZED`: proposed without support yet | |

The axes are independent. A pattern can be `OBSERVED` and `CONTRADICTED`; a published claim can be `DOCUMENTED` and `UNTESTED`. `REPRODUCED (same-data)` shows computational repeatability, not that the phenomenon is general.

## Useful Endpoints

This module should yield one or more of the following:

- a claim narrowed to its estimand;
- a construct gap that is itself a question;
- a missing group whose recovery would change the conclusion;
- a pattern to pass to [03-anomaly-triage.md](03-anomaly-triage.md), or an identification problem to pass to [07-identification-and-tests.md](07-identification-and-tests.md).

If the chain holds and the data suit the claim, say so and move on.
