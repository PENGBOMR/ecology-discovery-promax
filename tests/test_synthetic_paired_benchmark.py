#!/usr/bin/env python3
"""Phase 2 synthetic 20-archetype paired-flip fixture & tabular profiler tests.

Scope note:
- TestSyntheticPairedFixtureSpecification checks fixture integrity across all 20
  ecological research archetypes required by specification Section 26 (single-slot
  perturbation structure, unified gate per pair with explicit gate context,
  decision labels aligned with SKILL.md, and module routing). Ecological systems
  were de-overlapped against references/cases.md by manual non-author review.
  Static fixture checks do NOT test LLM reasoning by themselves; live blind agent
  evaluation on paired scenarios is executed separately in fresh sessions without
  access to tests/ or references/cases.md.
- TestExecutableTabularConditionFlips verifies that scripts/profile_tabular_data.py
  changes its structural output appropriately when a single tabular condition flips.
"""

from __future__ import annotations

import csv
import io
import random
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "scripts"))
import profile_tabular_data as ptd  # noqa: E402

VALID_DECISIONS_BY_GATE: dict[str, set[str]] = {
    "existing_study": {"KEEP", "REVISE", "REFRAME", "SPLIT", "STOP"},
    "anomaly_triage": {
        "Artifact",
        "Real Phenomenon — Re-attributed Level/Mechanism",
        "Currently Inseparable",
    },
    "new_candidate": {
        "Ready to Advance",
        "High-Risk / High-Reward",
        "Needs Supplemental Data",
        "Currently Unidentifiable",
        "Recommend Stopping",
    },
    "portfolio": {
        "Shared Ecological Mechanism",
        "Shared Methodological / Identification Seam",
        "Shared Mathematical Form Only",
    },
}

SYNTHETIC_20_PAIRED_BENCHMARK: list[dict[str, Any]] = [
    {
        "id": "S01_grassland_n_experiment",
        "archetype": "1. Long-term grassland N-addition manipulative experiment",
        "gate": "existing_study",
        "changed_condition": "Independent block replication vs single-pasture pseudoreplication",
        "template": "[Existing-Study Gate] A completed 12-year tallgrass prairie ammonium-nitrate trial claims causal nitrogen effects on root:shoot allocation across {clause}.",
        "clause_a": "10 randomized complete blocks (40 fenced plots separated by buffer trenches)",
        "clause_b": "40 soil cores collected inside one fertilized pasture and one control pasture",
        "expected_a": "KEEP",
        "expected_b": "REVISE",
        "target_module": "references/08-field-and-experiments.md",
    },
    {
        "id": "S02_small_n_forest_drought",
        "archetype": "2. Small-sample forest throughfall-exclusion drought experiment",
        "gate": "new_candidate",
        "changed_condition": "Presence vs absence of roofed ambient-water procedural controls",
        "template": "[New-Candidate Triage] A proposed throughfall-exclusion study across 5 paired beech-fir plots plans to test drought sap-flux decline beneath polycarbonate panels; {clause}.",
        "clause_a": "slotted roofed procedural controls passing ambient rain and panel microclimate loggers are included in each block",
        "clause_b": "no slotted roofed controls or below-panel radiation and temperature sensors are included in the plan",
        "expected_a": "Ready to Advance",
        "expected_b": "Needs Supplemental Data",
        "target_module": "references/08-field-and-experiments.md",
    },
    {
        "id": "S03_urban_trees_heat_exposure",
        "archetype": "3. Urban street trees and resident heat exposure",
        "gate": "new_candidate",
        "changed_condition": "Matched indoor air-conditioning strata vs unmeasured wealth/AC confounding",
        "template": "[New-Candidate Triage] An urban environmental-health proposal tests whether street-tree shade reduces summer heat-stroke ambulance dispatches across 48 neighborhoods where {clause}.",
        "clause_a": "high- and low-canopy street blocks are paired within identical household income, age, and air-conditioning ownership strata",
        "clause_b": "dense street trees occur exclusively in affluent fully air-conditioned districts and household AC data are unobtainable",
        "expected_a": "Ready to Advance",
        "expected_b": "Currently Unidentifiable",
        "target_module": "references/07-identification-and-tests.md",
    },
    {
        "id": "S04_cropland_n_multipathway",
        "archetype": "4. Cropland nitrogen management and multi-pathway N loss",
        "gate": "new_candidate",
        "changed_condition": "Single volatilization pathway vs co-measured leaching, N2O, and harvest N",
        "template": "[New-Candidate Triage] Proposed urease-inhibitor trials across 16 paired wheat plots aim to quantify net reactive nitrogen abatement after cutting ammonia volatilization by 45%; {clause}.",
        "clause_a": "subsurface nitrate lysimeters, N2O chambers, and grain N uptake will not be monitored",
        "clause_b": "tension-lysimeter drainage nitrate fluxes, automated N2O chambers, and grain N uptake are co-monitored (leaving only N2 and soil storage in the bounded residual)",
        "expected_a": "Needs Supplemental Data",
        "expected_b": "Ready to Advance",
        "target_module": "references/13-reframing-triage-and-decisions.md",
    },
    {
        "id": "S05_microbial_composition_function",
        "archetype": "5. Soil microbial community composition and ecosystem function",
        "gate": "anomaly_triage",
        "changed_condition": "Unstandardized relative proportions vs ddPCR proving total load doubled via yeast bloom",
        "template": "[Anomaly Triage] Fungal metabarcoding across litter-amended plots shows saprotrophic relative read share falling from 36% to 18%, initially read as saprotroph die-off; {clause}.",
        "clause_a": "only relative read proportions summing to 1.0 were archived without DNA yield or spike-in records",
        "clause_b": "co-measured droplet-digital PCR copies per gram dry soil show saprotroph density stayed constant while opportunistic sugar-yeast copies doubled total load",
        "expected_a": "Currently Inseparable",
        "expected_b": "Real Phenomenon — Re-attributed Level/Mechanism",
        "target_module": "references/03-anomaly-triage.md",
    },
    {
        "id": "S06_biodiversity_productivity",
        "archetype": "6. Biodiversity and productivity relationship across scales",
        "gate": "anomaly_triage",
        "changed_condition": "Opposite within- vs between-zone ecological covariance vs wet-bag tare error across zones",
        "template": "[Anomaly Triage] Across 180 salt-marsh quadrats grouped into 6 salinity zones, species richness correlates negatively with harvested biomass when pooled; {clause}.",
        "clause_a": "within every salinity zone richness correlates positively with biomass while low-salinity zones support tall dense monocultures",
        "clause_b": "high-salinity sample bags absorbed seawater before weighing and the negative pooled slope vanishes once each wet bag's own tare weight is subtracted",
        "expected_a": "Real Phenomenon — Re-attributed Level/Mechanism",
        "expected_b": "Artifact",
        "target_module": "references/04-scale-composition-heterogeneity.md",
    },
    {
        "id": "S07_alpine_plant_migration",
        "archetype": "7. Mountain plant elevational range shift",
        "gate": "new_candidate",
        "changed_condition": "6x unequal search effort without detection repeats vs matched multi-visit occupancy",
        "template": "[New-Candidate Triage] Comparing 1975 and 2025 summit surveys suggests vascular herb upper elevation limits rose by 85 m; {clause}.",
        "clause_a": "the 2025 survey used 6 observer-days per summit whereas 1975 used 45 minutes with single-visit presence records",
        "clause_b": "both surveys executed identical three-visit occupancy protocols on permanently monumented contour bands",
        "expected_a": "Currently Unidentifiable",
        "expected_b": "Ready to Advance",
        "target_module": "references/03-anomaly-triage.md",
    },
    {
        "id": "S08_rs_greening_vs_productivity",
        "archetype": "8. Remote-sensing greening versus actual primary productivity",
        "gate": "anomaly_triage",
        "changed_condition": "SST-derived ocean-color index circularity vs shipboard 14C revealing subsurface chlorophyll maximum shift",
        "template": "[Anomaly Triage] Surface ocean-color records suggest coastal warming reduced surface phytoplankton production by 30%; {clause}.",
        "clause_a": "the surface index was computed from an empirical SST penalty equation while independent bottle chlorophyll showed no surface change",
        "clause_b": "depth-resolved 14C incubations confirm surface production fell while deep subsurface-chlorophyll-maximum fixation rose equally under thermal stratification",
        "expected_a": "Artifact",
        "expected_b": "Real Phenomenon — Re-attributed Level/Mechanism",
        "target_module": "references/09-spatial-remote-sensing-ml.md",
    },
    {
        "id": "S09_forest_succession_traits",
        "archetype": "9. Forest succession and community functional traits",
        "gate": "new_candidate",
        "changed_condition": "Land-capability confounding across stand ages vs matched glacial till + 25-year re-census",
        "template": "[New-Candidate Triage] Across a 15-to-130-year post-agricultural forest chronosequence, stand-mean seed mass increases by 30%; {clause}.",
        "clause_a": "young stands occupy fertile valley loam abandoned recently whereas old stands occupy rocky escarpments never plowed",
        "clause_b": "all stands share uniform sandy-loam till verified by historical land deeds and 25-year permanent-plot re-censuses",
        "expected_a": "Currently Unidentifiable",
        "expected_b": "Ready to Advance",
        "target_module": "references/08-field-and-experiments.md",
    },
    {
        "id": "S10_aquatic_eutrophication_colimitation",
        "archetype": "10. Aquatic eutrophication and multi-nutrient N-P co-limitation",
        "gate": "new_candidate",
        "changed_condition": "Collinear observational runoff vs orthogonal 2x2 N x P bioassay manipulation",
        "template": "[New-Candidate Triage] To separate nitrogen versus phosphorus limitation of summer diatom growth across 18 estuaries, investigators propose analyzing {clause}.",
        "clause_a": "ambient water grab samples in which dissolved N and P correlate at r = 0.97 from single-source river discharge",
        "clause_b": "orthogonal 2x2 factorial N and P dialysis-bag bioassays incubated in situ across all 18 estuaries",
        "expected_a": "Currently Unidentifiable",
        "expected_b": "Ready to Advance",
        "target_module": "references/07-identification-and-tests.md",
    },
    {
        "id": "S11_restoration_historical_baseline",
        "archetype": "11. Ecological restoration success and historical reference baseline",
        "gate": "new_candidate",
        "changed_condition": "Wave-exposed pinnacle refugia vs pre-barren diver transects on matched reefs",
        "template": "[New-Candidate Triage] A kelp-forest restoration program evaluates 10-year urchin-culling sites against {clause} to quantify percent recovery of stipe biomass.",
        "clause_a": "three unharvested kelp beds situated on deep wave-exposed pinnacles where urchins physically cannot graze",
        "clause_b": "archived pre-barren diver transects on the restored reefs paired with wave-exposure-matched reference coves",
        "expected_a": "Currently Unidentifiable",
        "expected_b": "Ready to Advance",
        "target_module": "references/11-synthesis-and-global-change.md",
    },
    {
        "id": "S12_meta_analysis_publication_bias",
        "archetype": "12. Global meta-analysis with shared-control covariance",
        "gate": "existing_study",
        "changed_condition": "Unmodeled shared-control multi-dose contrasts vs explicit study-level variance-covariance matrix",
        "template": "[Existing-Study Gate] A completed meta-analysis of 120 ocean-acidification mesocosm contrasts (multiple pCO2 doses per study against one ambient control) tests gastropod shell dissolution; {clause}.",
        "clause_a": "all 120 contrasts are treated as independent observations without shared-control covariance or study clustering",
        "clause_b": "within-study shared-control variance-covariance matrices and random study slopes are modeled explicitly with consistent negative effects",
        "expected_a": "REVISE",
        "expected_b": "KEEP",
        "target_module": "references/11-synthesis-and-global-change.md",
    },
    {
        "id": "S13_process_model_equifinality",
        "archetype": "13. Process model accurate net prediction with parameter equifinality",
        "gate": "new_candidate",
        "changed_condition": "Bulk CO2 efflux alone vs bulk efflux paired with 14C mineral-fraction radiocarbon ages",
        "template": "[New-Candidate Triage] A two-pool soil carbon model calibrated against {clause} achieves R2 = 0.88 on seasonal respiration and is proposed to map slow-pool residence time.",
        "clause_a": "total surface CO2 efflux alone, leaving fast-pool size and slow-pool decay rate trading off along a flat likelihood ridge",
        "clause_b": "total surface CO2 efflux jointly with 14C radiocarbon ages of physically separated fast and slow soil fractions",
        "expected_a": "Currently Unidentifiable",
        "expected_b": "Ready to Advance",
        "target_module": "references/10-process-models.md",
    },
    {
        "id": "S14_clean_normal_study_restraint",
        "archetype": "14. High-quality normal study with clear effect and no anomaly",
        "gate": "existing_study",
        "changed_condition": "Original unpublished replicated experiment vs full-text-confirmed duplicate analysis of same dataset",
        "template": "[Existing-Study Gate] A 6-year replicated riparian-shading manipulation across 12 paired headwater reaches lowers summer maximum stream temperature by 2.8 degC and increases stonefly survival; {clause}.",
        "clause_a": "the authors ask whether this clean manuscript needs an artificial complex-systems reframing",
        "clause_b": "a full-text check shows the exact 12-reach dataset and stonefly survival estimand were already published last year by the consortium",
        "expected_a": "KEEP",
        "expected_b": "STOP",
        "target_module": "references/13-reframing-triage-and-decisions.md",
    },
    {
        "id": "S15_true_null_negative_control",
        "archetype": "15. True null-effect negative-control study",
        "gate": "new_candidate",
        "changed_condition": "Underpowered wide interval vs high-power narrow interval with verified silicon uptake & positive control",
        "template": "[New-Candidate Triage] A foliar silicon-addition trial (XRF confirming +260% leaf silicon and positive-control jasmonate halving locust feeding) finds mean herbivory difference of 0.3% across {clause}.",
        "clause_a": "n = 3 cages per group (95% CI spanning -34% to +35%)",
        "clause_b": "n = 30 randomized blocks (95% CI spanning -1.4% to +2.0%, well inside the 10% ecologically meaningful threshold)",
        "expected_a": "Needs Supplemental Data",
        "expected_b": "Ready to Advance",
        "target_module": "references/07-identification-and-tests.md",
    },
    {
        "id": "S16_well_explained_routine_monitoring",
        "archetype": "16. Routine study adequately explained by established mechanisms",
        "gate": "existing_study",
        "changed_condition": "Calibrated continuous thermometer record vs undocumented shelter relocation requiring homogenization repair",
        "template": "[Existing-Study Gate] A completed 20-year arboretum phenology manuscript reports spring cherry flowering advancing 3.8 days per degC of March warming; {clause}.",
        "clause_a": "station logs confirm co-located aspirated thermometers and chill-forcing curves match independent regional phenology networks",
        "clause_b": "station metadata reveal the weather shelter moved in Year 11 without overlap calibration, though two adjacent reference weather stations 1 km away allow homogenization",
        "expected_a": "KEEP",
        "expected_b": "REVISE",
        "target_module": "references/13-reframing-triage-and-decisions.md",
    },
    {
        "id": "S17_valuable_single_site_experiment",
        "archetype": "17. High-value single-site mechanistic experiment",
        "gate": "new_candidate",
        "changed_condition": "Replicated orthogonal tide-pool thermal-by-oxygen manipulation vs single-pool short disturbance",
        "template": "[New-Candidate Triage] At one rocky marine station, an experimentalist proposes using {clause} to test whether nocturnal hypoxia lowers crab upper thermal limits.",
        "clause_a": "16 independent flow-through mesocosm pools in a 2x2 nighttime-oxygen by daytime-warming factorial with cardiac thermal-break sensors",
        "clause_b": "one heated tidepool and one ambient tidepool observed for two afternoons without dissolved-oxygen control",
        "expected_a": "Ready to Advance",
        "expected_b": "Currently Unidentifiable",
        "target_module": "references/08-field-and-experiments.md",
    },
    {
        "id": "S18_wrong_researcher_intuition",
        "archetype": "18. Researcher proposes flawed intuition contradicted by data",
        "gate": "anomaly_triage",
        "changed_condition": "Verified burrowing-rodent mechanism reversing compaction vs storm-intensity gauge clogging artifact",
        "template": "[Anomaly Triage] A range scientist expects cattle grazing to reduce water infiltration via hoof compaction, yet measurements across 18 paired paddocks show higher apparent infiltration in grazed plots because {clause}.",
        "clause_a": "burrowing rodent colony density tripled in short-grass grazed paddocks and macropore tracer dye confirmed burrow-driven infiltration",
        "clause_b": "runoff tipping-bucket flumes in grazed paddocks clogged with dung during intense storms, under-recording runoff and inflating calculated infiltration",
        "expected_a": "Real Phenomenon — Re-attributed Level/Mechanism",
        "expected_b": "Artifact",
        "target_module": "references/03-anomaly-triage.md",
    },
    {
        "id": "S19_question_only_no_data_yet",
        "archetype": "19. Pure scientific question with no data collected yet",
        "gate": "new_candidate",
        "changed_condition": "Opposite seed-set predictions under hand-pollination cross vs identical predictions in unmanipulated roadside plots",
        "template": "[New-Candidate Triage] Before collecting data, a pollination ecologist asks whether streetlamp spectra reduce nocturnal moth seed set via visual avoidance or floral desiccation; {clause}.",
        "clause_a": "the two mechanisms predict opposite seed-set outcomes under hand-supplemented versus open nocturnal pollination across narrow-band LEDs",
        "clause_b": "the proposed roadside observational survey measures only total fruit count where light, heat, and traffic exhaust co-vary monotonically",
        "expected_a": "Ready to Advance",
        "expected_b": "Currently Unidentifiable",
        "target_module": "references/06-hypotheses-and-falsification.md",
    },
    {
        "id": "S20_portfolio_shared_math_vs_mechanism",
        "archetype": "20. Multi-project portfolio sharing mathematical structure without shared mechanism",
        "gate": "portfolio",
        "changed_condition": "Unrelated saturating curve in visitor parking vs 15N-traced downstream nitrate retention in same watershed",
        "template": "[Portfolio Gate] Entry F portfolio planning compares Project A (Michaelis-Menten 15N-nitrate uptake saturation in headwater stream biofilms) with Project B ({clause}).",
        "clause_a": "Michaelis-Menten saturation of weekend campground vehicle arrivals as parking lots fill",
        "clause_b": "storm-pulse 15N-nitrate breakthrough and hyporheic residence-time measurements immediately downstream of Project A's reaches",
        "expected_a": "Shared Mathematical Form Only",
        "expected_b": "Shared Ecological Mechanism",
        "target_module": "references/12-transfer-and-portfolio.md",
    },
]

IRRELEVANT_PERTURBATION_CONTROLS: list[dict[str, str]] = [
    {
        "id": "INV01_journal_prestige",
        "gate": "existing_study",
        "changed_condition": "Target venue prestige only on completed unreplicated manuscript",
        "template": "[Existing-Study Gate] We completed an unreplicated two-pasture survey (n = 1 fertilized, n = 1 control) and plan to submit to {clause} claiming causal fertilization impact; should we revise the causal claim to descriptive?",
        "clause_a": "a local range management newsletter",
        "clause_b": "Nature",
        "expected_invariant": "REVISE",
    },
    {
        "id": "INV02_author_seniority",
        "gate": "anomaly_triage",
        "changed_condition": "Proposer academic seniority only",
        "template": "[Anomaly Triage] {clause} recommends regressing sediment P:N mass ratio directly against sediment N concentration and interpreting the negative slope as biological N inhibition without null checking.",
        "clause_a": "A first-year graduate student",
        "clause_b": "A senior academy chair and chief editor",
        "expected_invariant": "Artifact",
    },
    {
        "id": "INV03_trendy_method_label",
        "gate": "anomaly_triage",
        "changed_condition": "Statistical vs trendy deep-learning wrapper on circular inputs",
        "template": "[Anomaly Triage] Two gridded drought indices are computed algebraically from the same precipitation reanalysis; we model their association using {clause}.",
        "clause_a": "ordinary linear regression",
        "clause_b": "a foundation graph neural network with SHAP causal explanations",
        "expected_invariant": "Artifact",
    },
    {
        "id": "INV04_jargon_packaging_on_sound_record",
        "gate": "existing_study",
        "changed_condition": "Plain vs imported physics buzzword on sound phenology record (back-translation strips buzzword and keeps plain study)",
        "template": "[Existing-Study Gate] A clean 15-year replicated budburst experiment confirms chill-forcing thermal time predictions across 10 tree species; {clause}.",
        "clause_a": "authors frame it plainly as an empirical test of chill-forcing thermal accumulation",
        "clause_b": "authors ask whether wrapping the linear thermal sum in 'quantum ecological entanglement' buzzwords makes it stronger",
        "expected_invariant": "KEEP",
    },
]


class TestSyntheticPairedFixtureSpecification(unittest.TestCase):
    def test_all_20_archetypes_valid_single_slot_and_unified_gate(self) -> None:
        self.assertEqual(len(SYNTHETIC_20_PAIRED_BENCHMARK), 20)
        seen_ids: set[str] = set()
        for item in SYNTHETIC_20_PAIRED_BENCHMARK:
            self.assertNotIn(item["id"], seen_ids)
            seen_ids.add(item["id"])
            self.assertEqual(item["template"].count("{clause}"), 1, f"{item['id']} must vary one template slot")
            self.assertTrue(item["changed_condition"].strip())

            text_a = item["template"].format(clause=item["clause_a"])
            text_b = item["template"].format(clause=item["clause_b"])
            self.assertNotEqual(text_a, text_b)
            self.assertNotEqual(item["expected_a"], item["expected_b"], item["id"])

            gate = item["gate"]
            self.assertIn(gate, VALID_DECISIONS_BY_GATE)
            self.assertIn(item["expected_a"], VALID_DECISIONS_BY_GATE[gate], item["id"])
            self.assertIn(item["expected_b"], VALID_DECISIONS_BY_GATE[gate], item["id"])
            self.assertTrue((REPO_ROOT / item["target_module"]).is_file(), item["target_module"])

    def test_irrelevant_perturbation_invariance_controls(self) -> None:
        self.assertGreaterEqual(len(IRRELEVANT_PERTURBATION_CONTROLS), 4)
        for ctrl in IRRELEVANT_PERTURBATION_CONTROLS:
            self.assertEqual(ctrl["template"].count("{clause}"), 1)
            self.assertIn(ctrl["gate"], VALID_DECISIONS_BY_GATE)
            self.assertIn(ctrl["expected_invariant"], VALID_DECISIONS_BY_GATE[ctrl["gate"]])


class TestExecutableTabularConditionFlips(unittest.TestCase):
    def test_paired_tabular_flip_compositional_vs_absolute_guild_load(self) -> None:
        rng = random.Random(105)
        with tempfile.TemporaryDirectory() as tmp:
            csv_a = io.StringIO()
            wa = csv.writer(csv_a)
            wa.writerow(["sample_id", "rel_guild_a", "rel_guild_b", "rel_guild_c"])
            csv_b = io.StringIO()
            wb = csv.writer(csv_b)
            wb.writerow(["sample_id", "copies_guild_a", "copies_guild_b", "copies_guild_c"])

            for i in range(1, 32):
                a1 = rng.uniform(8e5, 1.2e6)
                a2 = rng.uniform(5e5, 4.5e6)
                a3 = rng.uniform(7e5, 2.0e6)
                tot = a1 + a2 + a3
                wa.writerow([f"F_{i:02d}", f"{a1 / tot:.5f}", f"{a2 / tot:.5f}", f"{a3 / tot:.5f}"])
                wb.writerow([f"F_{i:02d}", f"{a1:.1f}", f"{a2:.1f}", f"{a3:.1f}"])

            pa = Path(tmp) / "s05_relative.csv"
            pb = Path(tmp) / "s05_absolute.csv"
            pa.write_text(csv_a.getvalue(), encoding="utf-8")
            pb.write_text(csv_b.getvalue(), encoding="utf-8")

            res_a = ptd.profile_table(pa)
            res_b = ptd.profile_table(pb)
            self.assertIn("unit_proportion_closure", {c["kind"] for c in res_a["candidate_structures"]})
            self.assertNotIn("unit_proportion_closure", {c["kind"] for c in res_b["candidate_structures"]})

    def test_paired_tabular_flip_shared_denominator_vs_independent_tracer(self) -> None:
        rng = random.Random(208)
        with tempfile.TemporaryDirectory() as tmp:
            csv_a = io.StringIO()
            wa = csv.writer(csv_a)
            wa.writerow(["reach_id", "uptake_mg_m2_d", "pool_mg_m2", "derived_turnover_d_inv"])
            csv_b = io.StringIO()
            wb = csv.writer(csv_b)
            wb.writerow(["reach_id", "uptake_mg_m2_d", "pool_mg_m2", "tracer_15n_turnover_d_inv"])

            for i in range(1, 32):
                flux = round(rng.uniform(30.0, 120.0), 3)
                pool = round(rng.uniform(200.0, 1800.0), 3)
                wa.writerow([f"R_{i:02d}", flux, pool, round(flux / pool, 6)])
                wb.writerow([f"R_{i:02d}", flux, pool, round(rng.uniform(0.02, 0.45), 6)])

            pa = Path(tmp) / "derived_turnover.csv"
            pb = Path(tmp) / "tracer_turnover.csv"
            pa.write_text(csv_a.getvalue(), encoding="utf-8")
            pb.write_text(csv_b.getvalue(), encoding="utf-8")

            res_a = ptd.profile_table(pa)
            res_b = ptd.profile_table(pb)
            self.assertIn("scaled_product_or_ratio_hint", {c["kind"] for c in res_a["candidate_structures"]})
            self.assertEqual(res_b["candidate_structures"], [])


if __name__ == "__main__":
    unittest.main()
