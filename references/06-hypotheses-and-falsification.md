# 06 Hypotheses and Falsification

Load this module when the open decision is which explanations are in play and what observation would eliminate one. It is the primary module for Entry E.

## Start With What the Theory Forbids

A theory that accommodates every outcome explains none. Ask: *if this mechanism operates, what should we not see?*

| Prediction type | Form | Illustration: light limits lake algae |
|---|---|---|
| Direction | Response rises, falls or does not change | Shading must not raise depth-integrated production |
| Scaling exponent | Slope on log axes within a stated range | Production scales with mean mixed-layer light with a stated exponent |
| Shape | Linear, saturating, unimodal or hysteretic | Response saturates at high light |
| Threshold | Change occurs near an independently derived value | Biomass collapses once mixing exceeds the critical depth |
| Timing | Lead, lag or order of events | The light change precedes the bloom |

Prefer predictions that are risky, meaning that they would be unlikely if the theory were false. "Temperature matters" forbids almost nothing.

Record predictions before viewing the relevant results and tag them `PRE-DATA`. A prediction written afterward is a description of the data. It can be useful, but tag it `POST-DATA`.

### When rivals share a sign

Two mechanisms often predict the same direction. Then the sign has no discriminating value and magnitude must do the work. Check precision before proceeding:

1. Derive the expected size or shape under each rival, including parameter uncertainty.
2. Compare the gap between rivals with the expected uncertainty of the estimate under the real design.
3. If the rival ranges overlap broadly, or the estimate is too coarse to separate them, find another contrast. Do not run the test and interpret the sign.

## Build Rivals Worth Beating

### `H0` is a serious baseline

`H0` means **no new mechanism is needed**. Choose the strongest applicable version:

- **Null**: no effect larger than the smallest ecologically relevant size.
- **Selection**: the pattern arises from which sites, species or survivors were sampled.
- **Measurement**: it arises from instruments, processing or arithmetic.
- **Known process**: an established mechanism is sufficient.

"Exactly zero effect" is rarely the baseline an informed skeptic would defend. If a known process can yield the pattern, that process is `H0`, and the new idea must predict something beyond it.

### `H1..Hk` are substantive alternatives

- Include each explanation that a knowledgeable opponent would support. There is no quota. Two real rivals are better than seven decorative ones.
- State each as a mechanism with an actor, a process and a consequence, not as a variable name.
- Mark each pair as **competing** (both cannot be the main explanation) or **coexisting** (both can operate). For coexisting mechanisms, ask how much each contributes and where dominance switches. Do not ask which one is true.
- Preserve distinct mechanisms that make identical predictions across currently feasible contrasts (`D28`): group them explicitly as an observational-equivalence class for the present design and record which added observation or manipulation would separate them.

**Strawman check**: would someone who favors this rival accept the wording? What is the best existing evidence for it? If neither answer is available, the rival has not been built.

### Principle 2: look behind functional groups

A difference between functional groups may come from something else that differs between them. Before writing "nitrogen fixers respond more because they fix nitrogen", check:

| Confounder | Question |
|---|---|
| Clade | Are group members close relatives, so that few independent origins of the trait exist? |
| Species | Do one or two abundant species create the group mean? |
| Region | Are the groups sampled in different places or by different teams? |
| Gradient | Do the groups occupy different parts of the climate, soil or disturbance range? |

Useful contrasts include trait variation within clades, co-occurring members of both groups, leave-one-species-out estimates, and the overlapping part of the gradient. If overlap is absent, the group claim is confounded in these data whatever the sample size. Modeling phylogeny handles residual relatedness; it does not create missing within-clade contrasts.

## Orthogonal Prediction Wedge Matrix

A **wedge** is an observation on which rivals disagree. Put rivals in columns and feasible observations in rows. Use `↑ / ↓ / 0`, or a distinct functional form when signs agree.

Illustration: savanna tree seedlings are scarce where grazers are abundant.

| Observation | `H0`: drier sites have both more grazers and fewer seedlings | `H1`: grazers eat or trample seedlings | `H2`: grazers remove grass, lowering fire intensity |
|---|---|---|---|
| Seedling survival inside fences, no fire | 0 | ↑ | 0 |
| Seedling survival when grass is clipped, fire present | 0 | 0 | ↑ |
| Grazer–seedling association at matched soil moisture | 0 | ↓ | ↑ |

The third row shows that `H2` predicts *more* seedlings with grazers, so it cannot explain the scarcity by itself. It may still partly offset `H1`. Writing the matrix exposes such mismatches before fieldwork.

Rules for reading and using the matrix:

1. A row with identical entries cannot discriminate, however significant the result.
2. Seek at least one row that separates each pair of rivals still in contention.
3. Prefer rows with **orthogonal** error sources, so that one flaw cannot produce every expected answer.
4. Mark a cell `?` when a hypothesis makes no commitment. Many `?` cells mean an underdeveloped hypothesis.
5. Include outcomes that no rival predicts and state what they would mean.
6. For coexisting mechanisms, predict the combined response, including cancellation.

Use [../templates/hypothesis-matrix.md](../templates/hypothesis-matrix.md) when several scales or regimes need comparison.

## Auxiliary Assumptions: Decide Before the Test

A test examines a hypothesis together with assumptions about instruments, scale, timing and background conditions. A failed prediction can therefore always be blamed on an assumption. Prevent that escape by listing in advance:

- each auxiliary assumption the prediction needs;
- how it will be checked independently of the main outcome;
- what the study will conclude if it fails.

For example, a predation-exclusion test assumes that cages exclude predators and do not alter flow. Camera records and partial cages check these points. If the checks pass and prey do not respond, the predation hypothesis takes the loss. "The cages may not have worked" is no longer available as an unexamined defense.

If an assumption fails its own check, the test is uninformative. It does not support the hypothesis.

## Progressive and Degenerative Patches

Changing a theory after a failed prediction is legitimate when the change takes on new risk.

| | Progressive patch | Degenerative patch |
|---|---|---|
| Content | Adds a mechanism or boundary with new consequences | Adds an exception matching the failed case |
| Test | Makes at least one new prediction that can be checked | Offers only a reinterpretation |
| Scope | States where the theory now applies and where it does not | Shrinks quietly after every failure |
| Example | "Facilitation fails above the salinity where the nurse plant closes its stomata" | "Facilitation was absent because the site was unusual" |

**Rule**: every patch must yield a new testable prediction before it is accepted. Tag it `POST-DATA` and test it on evidence that did not prompt it. Keep a count of patches. A sequence of patches without a successful new prediction is a reason to demote or retire the theory.

## Active Red-Team Falsification

Before recommending any candidate, attack it from these positions:

1. **Measurement skeptic**: produce the pattern with no change in the organism or ecosystem.
2. **Selection skeptic**: produce it through who was sampled, retained or examined.
3. **Rival theorist**: explain it equally well with an established process.
4. **Scale skeptic**: find a level or period at which it reverses.
5. **Boundary skeptic**: name a real system where the theory should hold but probably does not.
6. **Indifferent reader**: suppose the claim is true, and ask what anyone would do or believe differently.

For each attack, record the strongest version, the evidence that answers it, and whether it is answered, open or fatal. An attack is not answered by saying that it is unlikely. One fatal attack outweighs any number of supporting points. If no attack could be fatal, the hypothesis is too vague. Return to what it forbids.

## Useful Endpoints

Return a hypothesis with at least one prohibited outcome, a short set of rivals with a discriminating wedge, or a hypothesis merged, narrowed or retired. Pass the leading contrast to [07-identification-and-tests.md](07-identification-and-tests.md) for an identifiability verdict.
