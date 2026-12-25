# `ecology-discovery-promax` (`v0.1-trial`)

**Ecological Scientific Discovery, Research-Question Reframing, Autonomous Multi-Agent Orchestration & Competing-Hypothesis Design Skill (Zero-Dependency Python 3.10+ Toolkit)**  
**生态学科学发现、研究问题重构、多模型自主研究编排与竞争性假设设计技能（`v0.1-trial` 试用版，纯标准库零依赖工具包）**

> **Trial & Verification Status (`v0.1-trial`)**: The foundational **Layer 1** scientific discovery protocol and tabular profiler completed multi-round non-author cross-review (`NON-AUTHOR FINAL SIGN-OFF: PASS` for Layer 1) between **Claude** (`claude-opus-5-6`) and **Gemini** (`Gemini Carbon (High)`), and **Layer 2** Autonomous Multi-Agent Research Mode & Long-Term Memory is undergoing multi-round non-author cross-review, independent third-party audit, and offline contract verification (`P1`–`P9` empirical CLI probes). Live OpenAI Codex CLI interoperability was not verified during the original implementation cycle; provider availability is recorded strictly from runtime execution records without simulated outputs. Automated tests, deterministic offline adapter stubs, and blind synthetic paired vignettes verify structural integrity, epistemic state invariants, tabular asset profiling, and repository privacy hygiene—**they do not validate real-world scientific discovery efficacy**. Keep `v0.1-trial` status and explicit-only invocation (`allow_implicit_invocation: false`) until blind Phase 3 evaluation on held-out real ecological research passes.

`ecology-discovery-promax` operates **upstream** of manuscript drafting and peer review. It collaborates with ecological scientists to examine what is physically measured, separate mathematical or pipeline artifacts from real ecological processes (including compositional turnover and selective mortality), formulate competing mechanistic explanations, design the lowest-cost discriminating observation or experiment, and—just as importantly—**leave sound normal studies alone (`KEEP`) or recommend stopping unidentifiable dead ends**.

---

## Core Positioning vs. Sibling Skills / 功能边界与协同

| Skill | Core Responsibility | Relationship |
|---|---|---|
| **`ecology-discovery-promax`** *(this skill)* | *What is worth studying, what else could explain the observation, is the mechanism identifiable, what is the cheapest decisive test, and when should we keep the original study or stop?* | Upstream scientific thinking partner & autonomous discovery coordinator; freezes `discovery_handoff.json` when handing off to review (human-initiated, max 2 hops, never auto-loops). Layer 1 works 100% standalone. |
| **`ecology-review-promax`** | *Does an existing ecological manuscript's evidence support its claims, and are reviewer diagnoses/prescriptions valid?* | Downstream pre-submission scientific audit & reviewer-comment verification (`open_after_cold_read: true`). |
| **`nature-reviewer`** | General multi-disciplinary journal-style mock peer review | Downstream general venue simulation. |
| **`nature-statistics`** | Statistical test reporting completeness and wording polish | Downstream reporting stage after estimands are settled. |
| **`calibrated-scientific-defense`** | Post-review scientific stance calibration and surgical tracked manuscript edits | Downstream revision stage. |
| **`bopeng-coverletter-and-response`** | Submission cover letters and blue-black point-by-point Word rebuttals | Downstream journal correspondence. |

---

## Two-Layer Architecture / 双层解耦架构

1. **Layer 1 — Scientific Discovery Layer (`SKILL.md`, `references/01..14`, `templates/`)**: Works 100% standalone in any single-agent dialogue even if `scripts/orchestrate_discovery.py` and `scripts/discovery_orchestrator/` are absent.
2. **Layer 2 — Autonomous Multi-Agent Research Orchestrator (`scripts/orchestrate_discovery.py` + `scripts/discovery_orchestrator/`)**: Pure Python 3.10+ standard-library coordinator driving Phases `0–9` across `GeminiAdapter`, `ClaudeAdapter`, `CodexAdapter`, `AgoraAdapter` (optional local loopback health check), and `SingleAgentFallback` (`1` voice when `< 2` model families are active; zero absent-agent fabrication).

---

## Six Flexible Entry Routes / 六种独立研究入口

Researchers can enter from any route and switch mid-inquiry (sticky provenance tags `PRE-DATA` / `POST-DATA` and `COLD` / `PARTIAL` / `EXPOSED` always carry forward):

1. **Entry A — `Data-first` (`数据先行`)**: Audit data-generating processes (DGP), 11 relational `data–claim` statuses, effective replication levels, unused structure, and candidate tensions.
2. **Entry B — `Question-first` (`问题先行`)**: Stress-test belief-revision value, frontier counterevidence, competing mechanisms (`H0..Hk`), identifiability, and minimum viable experimental or observational design before data collection.
3. **Entry C — `Anomaly-first` (`异常先行`)**: State explicit prior expectation, compare Artificial vs. Natural coordinates, and classify into `Artifact`, `Real Phenomenon — Re-attributed Level/Mechanism` (e.g., species sorting rather than individual plasticity), or `Currently Inseparable`.
4. **Entry D — `Manuscript-first` (`完稿/拒稿重审`)**: Run `COLD` variable-first discovery when unexposed (or honest `EXPOSED` de-anchoring), then evaluate under a separate **`KEEP` (default) / `REVISE` / `REFRAME` / `SPLIT` / `STOP`** gate without forcing contrived stories onto clean studies.
5. **Entry E — `Theory-first` (`理论先行`)**: Audit axioms, conservation consistency, what the theory *forbids*, cross-disciplinary back-translation, and crucial counterexamples.
6. **Entry F — `Portfolio-first` (`多项目组合`)**: Separate **Shared Ecological Mechanism** from **Shared Methodological / Identification Seam** and **Shared Mathematical Form Only** across multiple projects without forced analogies.

---

## Key Scientific & Multi-Agent Safeguards / 核心科学与多模型防线

Every safeguard is honestly classified in code and documentation as `ENFORCED` (deterministic Python/OS invariant), `DETECTED` (hash/canary/audit tripwire), or `PROCEDURAL` (prompt contract / PI attestation / host-session rule):

- **Construct-to-Estimand Separation**: Explicitly distinguishes *ecological concept $\neq$ observable indicator $\neq$ proxy/product $\neq$ model output $\neq$ statistical estimand*.
- **Holdout-First Split & Universal `may_confirm()` Gate (`ENFORCED`)**: Phase 1 inspects raw workbooks with `--structure-only` (suppressing unapproved column distinct counts, whole-row duplicates, and raw `.xlsx` formula literals/examples) and splits linked tables along independent sampling units *before* profiling the discovery partition. Unrestricted pre-split profiles never enter proposal packets or visible reports. Phase 6 caps exploratory checks at `SURVIVED_PILOT_SCREENING`; `CONFIRMED_WITHIN_SCOPE` requires `may_confirm()` on a pre-committed, unseen `holdout` (one-time `SPENT` after PI `Decision F`) or `independent` error-source dataset for **both** `POST-DATA` and `PRE-DATA` claims.
- **SHA-256 Proposal Freeze, Idea Conservation & Anti-Popularity (`ENFORCED` + `DETECTED`)**: Phase 2 proposals freeze into `FREEZE_MANIFEST.json` before cross-review unlocks (`LATE_FROZEN` addenda never reopen Cycle 1); `check_conservation()` accounts for 100% of source ideas (`SPLIT_FROM` tracked); `proposer_count` is excluded from `CANDIDATE_QUESTION_MATRIX.csv` and ranking.
- **Never-Rolled-Back Append-Only Ledgers & Excel-Resilient Views (`ENFORCED`)**: `_internal/ledgers/{looks,tests,evidence,holdout,decisions,queries,provenance}.jsonl` survive `resume --checkpoint` without erasing looks or unspending holdouts; locked `.csv` views record `VIEW_SYNC_PENDING` without crashing.
- **Context-Stripped Falsification & `FULL-TEXT` Novelty Gate (`ENFORCED`)**: Phase 7 builds allow-listed packets with comment-stripped analysis code, all `PARENT_TEST_ID` family runs/nulls, and `looks_taken` counts. Recommending `STOP` as "already solved" requires `FULL-TEXT` depth with `quote_verified` text (`MEMORY` is excluded from `REFERENCES.bib`).
- **Human PI Governance (`Decision A–G`) & Non-Blocking Per-Question DAG**: Only critical field facts, divergent investments, irreducible disputes, extra budget, major pivots, confirmatory entry (`Decision F`), or outward/irreversible actions (`Decision G`) trigger an immediate 8-section `【需要PI参与的科学决策】` brief (`1–3` questions), while independent questions continue running.
- **Opt-In External 9-Table Long-Term Research Memory**: Disabled by default; stores structured cross-project JSONL + CSV views outside `<DATA_DIR>`, enforces unit-checked mandatory requirements (e.g., air temperature `Ta` in `degC` never matches `total_alkalinity`), flags reused datasets (`NOT_INDEPENDENT` -> inherited looks), notifies only the PI at startup, and withholds memory candidates from agents until after Phase 2 freezes.

---

## Repository Structure / 仓库结构

```text
ecology-discovery-promax/
├── SKILL.md                                           # Core protocol (v0.1-trial, <=200 lines)
├── README.md                                          # Bilingual overview, usage & trial limits
├── CHANGELOG.md                                       # Release history, review status & known limits
├── LICENSE                                            # MIT License
├── .gitignore / .gitattributes
├── .github/workflows/ci.yml                           # Ubuntu + Windows + macOS, Python 3.10–3.13 CI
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
│   ├── 14-autonomous-orchestration.md                 # Phases 0–9, Decision A–G, CLI & Long-Term Memory
│   └── cases.md                                       # Synthetic single-condition-flip discovery & restraint cases
├── templates/
│   ├── research-question.md                           # Progressive 15-element candidate card
│   ├── hypothesis-matrix.md                           # Multi-contrast competing mechanism wedge table
│   ├── evidence-matrix.csv                            # Relational data_status + 2-axis evidence matrix
│   ├── local-agent-prompt.md                          # Dynamic neutral local-agent delegation blueprint
│   ├── discovery-handoff.json                         # Unilateral handoff contract (max 2 hops)
│   ├── independent-discovery-12.md                    # 12-item Phase 2 blind proposal contract
│   ├── pi-decision-brief.md                           # 8-section PI Decision A–G brief template
│   └── research-design-24.md                          # 24-section frozen confirmatory research design
├── scripts/
│   ├── profile_tabular_data.py                        # Read-only .csv/.xlsx structural profiler (--structure-only)
│   ├── orchestrate_discovery.py                       # 10+4 CLI entrypoint for Autonomous Research Mode
│   └── discovery_orchestrator/                        # Pure-stdlib Phase 0–9 state, ledgers, safeguards & memory
└── tests/
    ├── test_ecology_discovery_promax.py               # Structure, profiler forensics, firewall & hygiene suite
    ├── test_synthetic_paired_benchmark.py             # 20-archetype paired-flip & declared-bundle benchmark suite
    └── test_discovery_orchestrator.py                 # Offline deterministic orchestration & safeguard suite
```

---

## CLI Toolkit: Tabular Profiler & Autonomous Orchestrator / 零依赖命令行工具

```bash
# 1. Read-only tabular profiler (full discovery scan or pre-split --structure-only check)
python -B scripts/profile_tabular_data.py ./field_measurements.csv --group-col block_id --redact site_code
python -B scripts/profile_tabular_data.py ./survey_workbook.xlsx --sheet Chemistry --structure-only --design-cols plot_id

# 2. Autonomous Multi-Agent Research Orchestrator (10 daily + 4 support commands)
# Note: Research advances only while the foreground CLI process is running (no background daemon).
# Keep custom --workspace and --memory-dir locations outside version-controlled folders or explicitly Git-ignored
# (default _RESEARCH_DISCOVERY/, *__discovery/, and _LONG_TERM_MEMORY/ directories are listed in .gitignore).
# Pass --allow-pilot-scripts at startup to grant one-time PI consent for executing Phase 6 pilot scripts.
python -B scripts/orchestrate_discovery.py doctor --data-dir ./project_data
python -B scripts/orchestrate_discovery.py start --data-dir ./project_data --mode Standard --allow-providers claude,gemini --allow-pilot-scripts
python -B scripts/orchestrate_discovery.py status --workspace ./project_data__discovery/_RESEARCH_DISCOVERY
python -B scripts/orchestrate_discovery.py disagreements --workspace ./project_data__discovery/_RESEARCH_DISCOVERY
python -B scripts/orchestrate_discovery.py decide --workspace ./project_data__discovery/_RESEARCH_DISCOVERY --decision-id DEC-001 --reply "Option 1: blocks are hydrologically isolated"
python -B scripts/orchestrate_discovery.py resume --workspace ./project_data__discovery/_RESEARCH_DISCOVERY
python -B scripts/orchestrate_discovery.py explore --workspace ./project_data__discovery/_RESEARCH_DISCOVERY --question Q001
python -B scripts/orchestrate_discovery.py falsify --workspace ./project_data__discovery/_RESEARCH_DISCOVERY --question Q001
# Optional 1-time holdout confirmation: register frozen plan/script FIRST, then authorize via select --unlock-holdout, then run:
python -B scripts/orchestrate_discovery.py explore --workspace ./project_data__discovery/_RESEARCH_DISCOVERY --question Q001 --confirm-holdout --register-plan-only --script-file ./confirm_q001.py
python -B scripts/orchestrate_discovery.py select --workspace ./project_data__discovery/_RESEARCH_DISCOVERY --questions Q001 --unlock-holdout --reply "Approve Q001 for formal Phase 9 design and 1-time holdout run"
python -B scripts/orchestrate_discovery.py explore --workspace ./project_data__discovery/_RESEARCH_DISCOVERY --question Q001 --confirm-holdout
python -B scripts/orchestrate_discovery.py handoff --workspace ./project_data__discovery/_RESEARCH_DISCOVERY --human-authorized
python -B scripts/orchestrate_discovery.py memory inspect --memory-dir ./_LONG_TERM_MEMORY

# 3. Run the full offline zero-dependency test suite
python -B -m unittest discover -s tests -v
```

---

## Example Invocations / 调用示例

During `v0.1-trial`, invoke explicitly by name (`ecology-discovery-promax`, `生态学科学发现ProMax`, or `科学发现ProMax`):

1. **Autonomous Research Mode (`Data-first`)**: *"调用 `ecology-discovery-promax`。数据目录：`./project_tidepools/`。启动自主科研模式（`Standard`），允许本地已授权模型参与独立发现，仅在涉及 `Decision A–G` 关键科学决策时联系我。"*
2. **Entry C (`Anomaly-first`, Layer 1 Dialogue)**: *"调用 `生态学科学发现ProMax`（Entry C）。我们在荒漠夜间啮齿类食籽实验中发现月圆夜种子盘剩余率突然升高 50%，但红外相机拍到的沙鼠访问频次并未减少。请先排查观测伪影与竞争解释，再设计最低成本区分检验。"*
3. **Entry D (`Manuscript-first`, Cold Start)**: *"Use `ecology-discovery-promax` (Entry D, `COLD`). Here are only our sampling design and variable dictionary (no title or abstract yet). Freeze 1–3 independent candidate questions first, then I will share our draft's conclusions to decide `KEEP`, `REFRAME`, or `STOP`."*

## License

MIT License. See [LICENSE](./LICENSE).
