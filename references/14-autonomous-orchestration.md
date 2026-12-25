# 14 Autonomous Orchestration and Long-Term Memory

Load this module when the user explicitly authorizes a multi-phase autonomous project, asks several models to work independently, or wants research memory across projects. For one question or one check, use the ordinary discovery loop.

## Two Layers

| Layer | Contents | Role |
|---|---|---|
| **1. Scientific** | `SKILL.md`, `references/`, `templates/`, optional [profiler](../scripts/profile_tabular_data.py) | All scientific reasoning; complete without Layer 2 |
| **2. Coordinator** (optional) | `scripts/orchestrate_discovery.py`, `scripts/discovery_orchestrator/` | Deterministic scheduling, ledgers, gates and packaging; no scientific opinion and no tie-breaking vote |

**Without Layer 2**, follow the same phases by hand: complete the templates, keep a dated list of looks and tests, and save each blind proposal before reading another. Every safeguard is then `PROCEDURAL`; say so.

## Workspace and Ledgers

- The default workspace is `<data-parent>/<data-name>__discovery/_RESEARCH_DISCOVERY/`; `--workspace <DIR>` overrides it. Raw data stay read-only.
- User-facing folders run from `00_PROJECT/` to `09_HANDOFF/`. Internal state and ledgers sit in `_internal/`.
- Seven append-only ledgers record looks, tests, evidence, holdout events, decisions, queries and provenance. They are **never rolled back**, even by `resume --checkpoint`: restoring a file cannot undo having seen a result.
- Agents return text and only the coordinator writes to the workspace. JSON and JSONL are authoritative; CSV files are regenerated views.

## Phases 0–9

**Phase 0. Initialize.** Record scope, mode, budget, script-execution consent (`start --allow-pilot-scripts`) and per-provider sharing tier (`NONE`, `BRIEF_ONLY`, `BRIEF_AND_AGGREGATES`, `ROW_LEVEL`). `ROW_LEVEL` sharing always needs `Decision G`. The local asset survey can run offline with no provider authorized.

**Phase 1. Audit data, holdout first.** The order is mandatory:

1. Inventory files. Extract design facts only from protocols and quarantine any conclusions.
2. Map sampling units and join keys via `--structure-only` (which suppresses unapproved distinct counts, whole-row duplicates, and raw `.xlsx` formula literals/examples). When unit count permits, split a holdout by independent unit across **all** linked tables; otherwise record `NOT_FEASIBLE`.
3. Profile the discovery partition only. Never pass unrestricted pre-split profiles into proposal packets or visible reports; withhold unsplittable shared files or mark them exposed.
4. Build `FACTS_ONLY_BRIEF.md` from an allow-list: design facts, discovery-partition univariate and algebraic structure, provenance and unknowns. Exclude outcome–predictor correlations, causal prose and anomaly verdicts. Raw departures are listed, not classified.

**Phase 2. Propose blind.** Each available model receives the same packet and completes [independent-discovery-12.md](../templates/independent-discovery-12.md). "No new question needed" is a valid answer. `FREEZE_MANIFEST.json` stores SHA-256 hashes, and no cross-reading starts until the cycle closes. A model that returns later files an addendum; it does not reopen the cycle. Record isolation honestly: a separate context that could still read files is not fully isolated.

**Phase 3. Merge without voting (`D28`).** Merge ideas only when the independent unit, estimand and discriminating prediction wedge all match; preserve different mechanisms as separate hypotheses (grouped as an explicit observational-equivalence set when current contrasts cannot separate them, naming the added observation needed). Every source idea must map to a candidate, a `SPLIT_FROM` link or a `KEEP` record. Omit `proposer_count` from matrices and packets: models share training data, so convergence prompts an audit. Unshortlisted ideas become `HOLD: BUDGET`, and a `SPARK` is not rejected for being incomplete.

**Phase 4. Search the literature.** Search three registers: the subfield, an adjacent quantitative discipline and the plain physical or biological process. Add a reverse search that tries to show the idea is already answered.

- Stopping a question as solved requires `FULL-TEXT` reading, a verified identifier, a `quote_verified` passage, and a matching estimand and scope.
- With no working search route, record `LITERATURE_UNAVAILABLE` and `Originality = UNVERIFIED`. `MEMORY` items never enter the bibliography.
- Build queries from generic constructs and methods. Never include paths, site identifiers, coordinates, unpublished numbers, pilot results or observed directions. Log every query.

**Phase 5. Debate with evidence.** Rotate advocate, skeptic and method verifier across questions, for at most three rounds. A stance may change only on newly registered evidence or a named `LOGICAL_DEFECT`; otherwise record `UNSUPPORTED_SHIFT` and keep both positions. If no new evidence appears, stop arguing. When a load-bearing dispute remains, still run one turn to design the test that would settle it.

**Phase 6. Run pilots on discovery data only.** Executing pilot scripts requires the explicit consent given by `--allow-pilot-scripts`. Each pilot needs all 15 fields before launch:

- Core: `TEST_ID`, `QUESTION_ID`, `HYPOTHESIS`, `COMPETING_EXPLANATIONS`, `EXPECTED_OBSERVATIONS`, `PRIMARY_METRIC`, `DATA_REQUIREMENTS`, `NEGATIVE_CONTROL`, `VALIDATION_DESIGN`, `RESOURCE_COST`, `STOP_CONDITION`.
- Custody: `PARENT_TEST_ID`, `PARTITION`, `ESTIMAND_VERSION`, `DECISION_RULE`.

Order pilots from algebra and closure, to turnover decomposition, to simulation under the real sampling hierarchy, to an empirical check. A negative control names its target threat, the unit permuted or compared, and the expected signature. Do not shuffle rows when plots, sites or animals are the independent units, and never reuse the tabular profiler's single descriptive shuffle as a scientific negative-control test. Log every run, including failures and nulls.

The highest pilot label is `SURVIVED_PILOT_SCREENING`. `CONFIRMED_WITHIN_SCOPE` requires `may_confirm`, for `PRE-DATA` and `POST-DATA` questions alike: a plan fixed before the run, the current estimand version, an identifiable estimand, an unseen `holdout` or `independent` partition, an error-source check and a supporting result. Opening the holdout needs `Decision F`, a registered question family and a multiplicity rule. It opens once and is then permanently `SPENT`.

**Phase 7. Falsify independently.** Prefer a model that did not propose the question. Its allow-listed packet contains facts, fixed-field hypotheses, equations, code with comments and docstrings removed, all test runs, control outcomes and look counts. The ten checks are:

1. Construct, indicator and estimand fidelity
2. Data generation, selection and missingness
3. Algebraic coupling, closure and shared upstream products
4. Pseudoreplication and independent error sources
5. Confounding, scale conflation and reverse causation
6. Turnover or selective mortality read as within-unit change
7. Auxiliary assumptions and negative-control adequacy
8. Sensitivity and multiplicity
9. An established `H0` or abiotic rival that explains as much
10. Sign-flip vulnerability, transport limits and triviality

`FAIL_FATAL` requires a reproducible calculation, a verified `FULL-TEXT` source or an explicit design contradiction. A fatal claim resting on opinion becomes `CONTESTED_FATAL`: hold the question, then verify again or raise `Decision C`.

**Phase 8. Decide per question.** For an existing study, run the `KEEP` check first, using [module 13](13-reframing-triage-and-decisions.md). Then apply four hard gates to each candidate:

| Gate | Requirement |
|---|---|
| `G1` | Construct and estimand validity |
| `G2` | Artifact and turnover separation |
| `G3` | Structural and practical identifiability |
| `G4` | Survival of Phase 7 fatal falsification |

Return `GO`, `REFRAME`, `HOLD` or `STOP`. `GO` requires an explicit `PASS` on all four; `UNKNOWN` leads to `HOLD`. Rate **all eleven** diagnostic columns (`D05`–`D15`) exclusively with the locked qualitative vocabulary `LOW`, `MEDIUM`, `HIGH` or `UNKNOWN` (`§3.4`), with **no weighted composite total** (`D01`, unlike [module 13](13-reframing-triage-and-decisions.md)'s optional single-agent scaffold). Every substantive rating (`LOW`, `MEDIUM` or `HIGH`) across `D05`–`D15` requires cited evidence-ledger IDs (`evidence_ids`; record `UNKNOWN` when verified evidence is absent; retain machine-readable ledger statuses such as `HOLDOUT_LOCKED` or `SURVIVED_PILOT_SCREENING` as supporting facts), and `D15` is context-only and strictly forbidden in ranking or gating (`D40`):

| Column | Locked `LOW/MEDIUM/HIGH/UNKNOWN` Assessment (+ Supporting Fact) | Column | Locked `LOW/MEDIUM/HIGH/UNKNOWN` Assessment (+ Supporting Fact) |
|---|---|---|---|
| `D05_scientific_importance` | Scientific importance (evidence ID required) | `D11_pilot_control_robustness` | Phase 6 premise & control robustness (fact: pilot status, max `SURVIVED_PILOT_SCREENING`) |
| `D06_belief_revision_potential` | Belief-revision potential (evidence ID required) | `D12_confirmatory_availability` | Confirmatory validation availability (`holdout` / external; fact: `HOLDOUT_LOCKED` / `EXTERNAL_REQUIRED`) |
| `D07_informative_null_mde` | Informative null-result value (`MDE`; fact: bounds/MDE specified) | `D13_feasibility_reversibility` | Practical feasibility, cost & reversibility (evidence ID required) |
| `D08_substantive_novelty_depth` | Substantive novelty & verified reading depth (fact: `SCREENED_OPEN` / `SOLVED_IN_FULLTEXT`) | `D14_management_decision_leverage` | Real-world / management decision leverage & field/ethical safety (evidence ID required) |
| `D09_hypothesis_wedge_strength` | Competing-hypothesis wedge strength vs uncertainty (evidence ID required) | `D15_program_connectivity_context_only` | Long-term program connectivity (fact: `MEMORY_LINKED`; **context only; never rank on `D15`**) |
| `D10_error_source_replication` | Independent error-source replication & data adequacy (evidence ID required) | | |

One question waiting on the PI does not delay another.

**Phase 9. Freeze and hand off.** Complete `RESEARCH_DESIGN_v01.md` from [research-design-24.md](../templates/research-design-24.md). Later edits create `v02`. Each figure bundle holds six files: `figure.png` or `figure.svg`, `data.csv`, `plot.py`, `caption.md`, `statistics.csv` and `conclusion.md`. `RESEARCH_HANDOFF.zip` is allow-listed and privacy-scanned; it excludes raw data, internal state and private memory.

## PI Decisions

Write a brief from [pi-decision-brief.md](../templates/pi-decision-brief.md), titled `【需要PI参与的科学决策】`, as soon as a trigger occurs. It has 8 sections and asks 1–3 questions. Unaffected branches continue.

| Category | Trigger |
|---|---|
| `Decision A` | Missing key field, site or experimental background knowledge that determines independent units, constructs or identifiability |
| `Decision B` | Multiple gate-passing directions require divergent resource investments that low-cost checks cannot separate |
| `Decision C` | Unresolved load-bearing scientific or identifiability dispute among agents or in Phase 7 falsification, including `CONTESTED_FATAL` |
| `Decision D` | Exceeding the compute or call budget, enabling metered paid APIs, new fieldwork or experiments, or unauthorized external services |
| `Decision E` | Major direction change, existing study failing `KEEP`, or core prior hypothesis refuted or hitting its stop condition |
| `Decision F` | Entering formal confirmatory Phase 9 (`RESEARCH_DESIGN_v01.md` freeze) or opening a one-time `holdout` partition |
| `Decision G` | Any irreversible or outbound action: modifying raw data, exporting row-level unpublished data or figures, external transmission, or publication |

The categories apply with or without the coordinator. If an event meets several, name each one in the brief. Keep the PI's reply verbatim and note whether it was direct or relayed. Silence is not approval, and a choice directs work without changing evidence tags.

## Commands (`10 + 4`)

Run as `python scripts/orchestrate_discovery.py <command>`; use `--help` for options.

| Primary | Purpose | Primary | Purpose |
|---|---|---|---|
| `start` | Create a project; `--allow-pilot-scripts` records pilot consent | `falsify` | Run Phase 7 checks |
| `status` | Show state and next actions | `select` | Record chosen questions |
| `resume` | Continue saved work | `portfolio` | Compare projects |
| `disagreements` | List open disputes | `pause` | Stop at a safe point |
| `explore` | Extend exploration | `handoff` | Build the final package |

Support commands: `doctor` checks tools without billable calls; `submit` ingests a host-session response; `decide` records a PI reply; `memory` takes `inspect`, `enable`, `disable` or `purge`.

- Exit codes: `0` success, `1` error, `10` waiting for the PI, `20` host action required, `30` blocked. After `20`, answer the packet in the host session, then run `submit` and `resume`.
- Agent-call caps are `Quick` 10, `Standard` 40, `Deep` 100 and `Continuous` 40 per cycle. Falsification calls are reserved in advance, and new branches stop at 80% of budget.

## Honest Limits

- **No daemon.** `Continuous` means resumable cycles. Nothing runs after the process or host session ends.
- **Absent models (`INV-04`).** Record the actual status, such as `NOT_INSTALLED`, `NOT_AUTHORIZED`, `QUOTA_EXHAUSTED` or `TIMEOUT`. An absent model has no proposal, hash, stance or sign-off.
- **Single agent.** Roles played by one model family count as one voice, tagged `SAME_MODEL_ROLE`. Do not call this independent review.
- **Safeguard labels.** `ENFORCED` means code or the operating system blocks the action. `DETECTED` means a hash, canary or audit can reveal it afterwards. `PROCEDURAL` means it depends on instructions or attestation. Pilot staging prevents accidental reads; it is not a security sandbox.

## Long-Term Research Memory

Memory is off until the PI opts in. Store it outside the data folder and keep it out of version control (default `_RESEARCH_DISCOVERY/`, `*__discovery/` and `_LONG_TERM_MEMORY/` are Git-ignored; add an explicit `.gitignore` rule before placing any custom `--memory-dir` or `--workspace` inside a repository). Its nine tables are `research_assets`, `scientific_questions`, `rejected_hypotheses`, `unresolved_anomalies`, `research_opportunities`, `mechanism_library`, `data_gaps`, `personal_decisions` and `cross_project_connections`.

- **After the freeze only.** Startup matches go to the PI, never into the brief or blind packets. After the freeze they enter as `source: MEMORY`, without priority. A host that saw matches earlier is at least `PARTIAL`.
- **Match on requirements.** Construct, verified units, independent unit, sample size and grain must all fit. A shared column name is not a match.
- **Reused data stay used.** A re-exported or overlapping dataset is `NOT_INDEPENDENT` and inherits earlier looks.
- **A past rejection has a scope.** Report its taxon, biome, scale and estimand, then check whether the same structural trap applies here.
- `PROJECT_ONLY` entries do not cross projects. `purge` physically removes an entry.
