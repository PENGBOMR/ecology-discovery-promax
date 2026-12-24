# `ecology-discovery-promax` (`v0.1-trial`)

**Ecological Scientific Discovery, Research-Question Reframing & Competing-Hypothesis Design Skill (Zero-Dependency Python 3.10+ Toolkit)**  
**生态学科学发现、研究问题重构与竞争性假设设计技能（`v0.1-trial` 试用版，纯标准库零依赖工具包）**

> **Trial & Verification Status (`v0.1-trial`)**: Independently designed, cross-critiqued, and verified across multi-round non-author cross-reviews (`NON-AUTHOR FINAL SIGN-OFF: PASS`) by **Claude** (`claude-opus-5-6`) and **Gemini** (`Gemini Carbon (High)`). **OpenAI Codex** did not participate in this `v0.1-trial` cycle due to quota exhaustion (no Codex design or sign-off is simulated; third-party Codex audit remains pending). Automated tests and blind synthetic paired vignettes verify structural integrity, vocabulary contracts, tabular asset profiling on seeded and random-null fixtures, and repository privacy hygiene—**they do not validate real-world scientific discovery efficacy**. Keep `v0.1-trial` status and explicit-only invocation (`allow_implicit_invocation: false`) until blind Phase 3 evaluation on held-out real ecological research passes.

`ecology-discovery-promax` operates **upstream** of manuscript drafting and peer review. It collaborates with ecological scientists to examine what is physically measured, separate mathematical or pipeline artifacts from real ecological processes (including compositional turnover and selective mortality), formulate competing mechanistic explanations, design the lowest-cost discriminating observation or experiment, and—just as importantly—**leave sound normal studies alone (`KEEP`) or recommend stopping unidentifiable dead ends**.

---

## Core Positioning vs. Sibling Skills / 功能边界与协同

| Skill | Core Responsibility | Relationship |
|---|---|---|
| **`ecology-discovery-promax`** *(this skill)* | *What is worth studying, what else could explain the observation, is the mechanism identifiable, what is the cheapest decisive test, and when should we keep the original study or stop?* | Upstream scientific thinking partner; freezes `discovery_handoff.json` when handing off to review (human-initiated, max 2 hops, never auto-loops). Works 100% standalone. |
| **`ecology-review-promax`** | *Does an existing ecological manuscript's evidence support its claims, and are reviewer diagnoses/prescriptions valid?* | Downstream pre-submission scientific audit & reviewer-comment verification (`open_after_cold_read: true`). |
| **`nature-reviewer`** | General multi-disciplinary journal-style mock peer review | Downstream general venue simulation. |
| **`nature-statistics`** | Statistical test reporting completeness and wording polish | Downstream reporting stage after estimands are settled. |
| **`calibrated-scientific-defense`** | Post-review scientific stance calibration and surgical tracked manuscript edits | Downstream revision stage. |
| **`bopeng-coverletter-and-response`** | Submission cover letters and blue-black point-by-point Word rebuttals | Downstream journal correspondence. |

---

## Six Flexible Entry Routes / 六种独立研究入口

Researchers can enter from any route and switch mid-inquiry (sticky provenance tags `PRE-DATA` / `POST-DATA` and `COLD` / `PARTIAL` / `EXPOSED` always carry forward):

1. **Entry A — `Data-first` (`数据先行`)**: Audit data-generating processes (DGP), 11 relational `data–claim` statuses, effective replication levels, unused structure, and candidate tensions.
2. **Entry B — `Question-first` (`问题先行`)**: Stress-test belief-revision value, frontier counterevidence, competing mechanisms (`H0..Hk`), identifiability, and minimum viable experimental or observational design before data collection.
3. **Entry C — `Anomaly-first` (`异常先行`)**: State explicit prior expectation, compare Artificial vs. Natural coordinates, and classify into `Artifact`, `Real Phenomenon — Re-attributed Level/Mechanism` (e.g., species sorting rather than individual plasticity), or `Currently Inseparable`.
4. **Entry D — `Manuscript-first` (`完稿/拒稿重审`)**: Run `COLD` variable-first discovery when unexposed (or honest `EXPOSED` de-anchoring), then evaluate under a separate **`KEEP` (default) / `REVISE` / `REFRAME` / `SPLIT` / `STOP`** gate without forcing contrived stories onto clean studies.
5. **Entry E — `Theory-first` (`理论先行`)**: Audit axioms, conservation consistency, what the theory *forbids*, cross-disciplinary back-translation, and crucial counterexamples.
6. **Entry F — `Portfolio-first` (`多项目组合`)**: Separate **Shared Ecological Mechanism** from **Shared Mathematical Form Only** across multiple projects to build coherent long-term programs without forced analogies.

---

## Key Scientific Safeguards / 核心科学防线

- **Construct-to-Estimand Separation**: Explicitly distinguishes *ecological concept $\neq$ observable indicator $\neq$ proxy/product $\neq$ model output $\neq$ statistical estimand*.
- **Anti-HARKing Provenance (`PRE-DATA` vs. `POST-DATA`)**: Questions generated after inspecting a dataset carry a permanent `POST-DATA` tag (`looks_taken`); re-slicing the same dataset can **falsify or screen artifacts**, never confirm the hypothesis.
- **Two-Axis Evidence Taxonomy**: Separates **Evidence Source** (`OBSERVED`, `DERIVED`, `MODELLED`, `DOCUMENTED`, `INFERRED`, `HYPOTHESIZED`) from **Test Status** (`UNTESTED`, `REPRODUCED` [same-data / independent-data / independent-method], `CONTRADICTED`, `UNIDENTIFIABLE`, `UNAVAILABLE`).
- **Three-Tier Maturity (`SPARK -> TENSION -> QUESTION`)**: Protects unconventional hunches at `SPARK` without bureaucratic form-filling while requiring full 15-element rigor, identifiability verdicts, and failure conditions at `QUESTION`.
- **Restraint & Bounded Prioritization**: Separates `KEEP` on sound studies from 5-bucket candidate triage (`Ready to Advance`, `High-Risk / High-Reward`, `Needs Supplemental Data`, `Currently Unidentifiable`, `Recommend Stopping`). The 100-point reference scaffold is **off by default**, uses discrete `0% / 50% / 100%` weight buckets when requested, forbids novelty scores from overriding low identifiability, and never predicts journal acceptance.

---

## Repository Structure / 仓库结构

```text
ecology-discovery-promax/
├── SKILL.md                                           # Core protocol (v0.1-trial, <=200 lines)
├── README.md                                          # Bilingual overview, usage & trial limits
├── CHANGELOG.md                                       # Release history, review status & known limits
├── LICENSE                                            # MIT License
├── .gitignore / .gitattributes
├── .github/workflows/ci.yml                           # Ubuntu + Windows, Python 3.10–3.13 CI
├── agents/openai.yaml                                 # Explicit-invocation trial policy
├── references/
│   ├── 01-constructs-and-data-generation.md           # Construct chain, DGP & 11 data-status classes
│   ├── 02-literature-and-novelty.md                   # Multi-register search, depth tags & 3 novelty tests
│   ├── 03-anomaly-triage.md                           # Artificial vs natural coordinates & 3-way triage
│   ├── 04-scale-composition-heterogeneity.md          # Scale shifts, Price turnover & 4 fake conditionalities
│   ├── 05-question-generation.md                      # 8 generative lens clusters & SPARK->TENSION->QUESTION
│   ├── 06-hypotheses-and-falsification.md             # Competing mechanisms, prediction wedges & falsification
│   ├── 07-identification-and-tests.md                 # Estimands, DGP simulation & flexible MVT ladder
│   ├── 08-field-and-experiments.md                    # Field observations, manipulations & small-N leverage
│   ├── 09-spatial-remote-sensing-ml.md                # Proxies, product circularity, spatial nulls & ML residuals
│   ├── 10-process-models.md                           # Conservation residuals & conditional model failures
│   ├── 11-synthesis-and-global-change.md              # Cross-DB equivalence, multi-driver & meta-analysis
│   ├── 12-transfer-and-portfolio.md                   # Cross-disciplinary isomorphism & Entry F portfolios
│   ├── 13-reframing-triage-and-decisions.md           # Entry D KEEP gate, 5-way triage, dialogue & handoff
│   └── cases.md                                       # Synthetic single-condition-flip discovery & restraint cases
├── templates/
│   ├── research-question.md                           # Progressive 15-element candidate card
│   ├── hypothesis-matrix.md                           # Multi-contrast competing mechanism wedge table
│   ├── evidence-matrix.csv                            # Relational data_status + 2-axis evidence matrix
│   ├── local-agent-prompt.md                          # Dynamic neutral local-agent delegation blueprint
│   └── discovery-handoff.json                         # Unilateral handoff contract (max 2 hops)
├── scripts/
│   └── profile_tabular_data.py                        # Pure-stdlib read-only .csv/.xlsx structural profiler
└── tests/
    ├── test_ecology_discovery_promax.py               # Phase 1 structure, profiler forensics & hygiene suite
    └── test_synthetic_paired_benchmark.py             # Phase 2 20-archetype paired-flip fixture & profiler suite
```

---

## Zero-Dependency Tabular Asset Profiler / 零依赖表格结构扫描器

`scripts/profile_tabular_data.py` uses **Python 3.10+ standard library only** to inspect `.csv`/`.tsv` and multi-sheet `.xlsx` files strictly read-only. It reports missingness, sentinel codes (`-9999`), group-level covariate invariance (`--group-col`), normalized `.xlsx` `<f>` formulas, hidden worksheets/rows/columns, and display-precision-checked two-operand candidate structures (contiguous/subset constant-sum closures, `A ~= B +/- C`, and scaled products/ratios `A ~= k * B * C` contrasted against a fixed-seed random-permutation null). It outputs **no data rows**, and suppresses `min`/`median`/`max` summaries for columns recognized as coordinates or listed in `--redact`.

```bash
# Profile a CSV dataset or multi-sheet Excel workbook
python -B scripts/profile_tabular_data.py field_measurements.csv --group-col block_id --redact site_code
python -B scripts/profile_tabular_data.py survey_workbook.xlsx --sheet Chemistry --columns NO3,NH4,DIN

# Run the zero-dependency test suite
python -B -m unittest discover -s tests -v
```

---

## Example Invocations / 调用示例

During `v0.1-trial`, invoke explicitly by name (`ecology-discovery-promax`, `生态学科学发现ProMax`, or `科学发现ProMax`):

1. **Entry A (`Data-first`)**: *"Use `ecology-discovery-promax` (Discussion mode). We have 6 years of benthic chamber oxygen and nutrient fluxes across 18 rocky-shore tidepools (`tidepool_fluxes.xlsx`). Before running models, audit the constructs/DGP and identify what competing mechanisms this design can separate."*
2. **Entry C (`Anomaly-first`)**: *"调用 `生态学科学发现ProMax`（Entry C）。我们在荒漠夜间啮齿类食籽实验中发现月圆夜种子盘剩余率突然升高 50%，但红外相机拍到的沙鼠访问频次并未减少。请先排查观测伪影与竞争解释，再设计最低成本区分检验。"*
3. **Entry D (`Manuscript-first`, Cold Start)**: *"Use `ecology-discovery-promax` (Entry D, `COLD`). Here are only our sampling design and variable dictionary (no title or abstract yet). Freeze 1–3 independent candidate questions first, then I will share our draft's conclusions to decide `KEEP`, `REFRAME`, or `STOP`."*

## License

MIT License. See [LICENSE](./LICENSE).
