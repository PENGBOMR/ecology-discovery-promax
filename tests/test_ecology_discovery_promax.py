#!/usr/bin/env python3
"""Phase 1 zero-dependency engineering, profiler forensics, and hygiene tests.

Note: Passing these automated tests verifies structural integrity, vocabulary
contracts, tabular profiler determinism/zero-false-positive behavior across
edge cases, and repository privacy hygiene. It does NOT validate real-world
scientific discovery capability on held-out ecological studies (Phase 3).
"""

from __future__ import annotations

import ast
import csv
import io
import json
import os
import random
import re
import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPT_PATH = REPO_ROOT / "scripts" / "profile_tabular_data.py"
sys.path.insert(0, str(REPO_ROOT / "scripts"))
import profile_tabular_data as ptd  # noqa: E402

EXPECTED_LINE_BUDGETS = {
    "SKILL.md": 200,
    "references/01-constructs-and-data-generation.md": 140,
    "references/02-literature-and-novelty.md": 130,
    "references/03-anomaly-triage.md": 130,
    "references/04-scale-composition-heterogeneity.md": 120,
    "references/05-question-generation.md": 130,
    "references/06-hypotheses-and-falsification.md": 130,
    "references/07-identification-and-tests.md": 150,
    "references/08-field-and-experiments.md": 120,
    "references/09-spatial-remote-sensing-ml.md": 140,
    "references/10-process-models.md": 100,
    "references/11-synthesis-and-global-change.md": 100,
    "references/12-transfer-and-portfolio.md": 100,
    "references/13-reframing-triage-and-decisions.md": 150,
    "references/14-autonomous-orchestration.md": 160,
    "references/cases.md": 160,
}

EXPECTED_TEMPLATES = [
    "templates/research-question.md",
    "templates/hypothesis-matrix.md",
    "templates/evidence-matrix.csv",
    "templates/local-agent-prompt.md",
    "templates/discovery-handoff.json",
    "templates/independent-discovery-12.md",
    "templates/pi-decision-brief.md",
    "templates/research-design-24.md",
]

DATA_STATUSES_11 = {
    "Direct observation",
    "Derived observation",
    "Metadata",
    "Proxy",
    "Remote sensing estimate",
    "Model output",
    "Reanalysis",
    "Imputed value",
    "Assumed parameter",
    "Counterfactual scenario",
    "Unknown",
}

EVIDENCE_SOURCES_6 = {
    "OBSERVED",
    "DERIVED",
    "MODELLED",
    "DOCUMENTED",
    "INFERRED",
    "HYPOTHESIZED",
}

TEST_STATUSES_5 = {
    "UNTESTED",
    "REPRODUCED",
    "CONTRADICTED",
    "UNIDENTIFIABLE",
    "UNAVAILABLE",
}


def _build_test_xlsx() -> tuple[bytes, list[str]]:
    """Build synthetic multi-sheet XLSX (including shared formulas & extended coord names)."""
    workbook_xml = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
          xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets>
    <sheet name="FieldData" sheetId="1" r:id="rId1"/>
    <sheet name="RawCalibration" sheetId="2" state="hidden" r:id="rId2"/>
  </sheets>
</workbook>"""

    rels_xml = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
  <Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet2.xml"/>
</Relationships>"""

    headers = [
        "grid_cell_id",
        "decimalLatitude",
        "decimalLongitude",
        "Latitude(°N)",
        "UTM_E",
        "东经",
        "X",
        "nest_voucher_id",
        "grid_mat_c",
        "conc_g_kg",
        "bd_g_cm3",
        "stock_mg_ha",
        "uncached_calc",
    ]
    shared_strings = list(headers) + ["G1", "G2", "G3", "G4"]
    ss_items = "".join(f"<si><t>{s}</t></si>" for s in shared_strings)
    ss_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        f'<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" count="{len(shared_strings)}" uniqueCount="{len(shared_strings)}">{ss_items}</sst>'
    )

    rng = random.Random(20261224)
    rows_xml_parts: list[str] = []
    h_cells = "".join(
        f'<c r="{chr(ord("A") + idx)}1" t="s"><v>{idx}</v></c>'
        for idx in range(len(headers))
    )
    rows_xml_parts.append(f'<row r="1">{h_cells}</row>')

    secret_strings: list[str] = []
    grid_temps = {"G1": 8.4, "G2": 11.2, "G3": 14.7, "G4": 17.9}
    shared_master_emitted = False
    for r_num in range(2, 30):
        g_idx = (r_num - 2) % 4
        g_name = f"G{g_idx + 1}"
        g_ss_id = len(headers) + g_idx
        lat_s = f"{37.849123 + r_num * 0.001:.6f}"
        lon_s = f"{-119.538421 - r_num * 0.001:.6f}"
        lat_deg_s = f"{41.123456 + r_num * 0.001:.6f}"
        utm_e_s = f"{543210.12 + r_num:.2f}"
        cn_lon_s = f"{121.654321 + r_num * 0.001:.6f}"
        bare_x_s = f"{654321.98 + r_num:.2f}"
        voucher_num = f"{9876500 + r_num}"
        secret_strings.extend([lat_s, lon_s, lat_deg_s, utm_e_s, cn_lon_s, bare_x_s, voucher_num])

        mat = grid_temps[g_name]
        conc = round(12.0 + rng.uniform(0.5, 25.0), 3)
        bd = round(0.85 + rng.uniform(0.05, 0.55), 3)
        if g_name == "G4" and ((r_num - 2) // 4) % 2 == 0:
            conc_cell = ""
            stock_cell = ""
        else:
            stock = round(3.0 * conc * bd, 3)
            conc_cell = f'<c r="J{r_num}"><v>{conc}</v></c>'
            # Realistic Excel shared formula fill-down: master on first cell, si="0" only on later cells
            if not shared_master_emitted:
                stock_cell = f'<c r="L{r_num}"><f t="shared" ref="L2:L29" si="0">3*J{r_num}*K{r_num}</f><v>{stock}</v></c>'
                shared_master_emitted = True
            else:
                stock_cell = f'<c r="L{r_num}"><f t="shared" si="0"/><v>{stock}</v></c>'
        uncached = f'<c r="M{r_num}"><f>J{r_num}/K{r_num}</f></c>'
        styled_empty = f'<c r="N{r_num}" s="1"/>'
        row_xml = (
            f'<row r="{r_num}">'
            f'<c r="A{r_num}" t="s"><v>{g_ss_id}</v></c>'
            f'<c r="B{r_num}"><v>{lat_s}</v></c>'
            f'<c r="C{r_num}"><v>{lon_s}</v></c>'
            f'<c r="D{r_num}"><v>{lat_deg_s}</v></c>'
            f'<c r="E{r_num}"><v>{utm_e_s}</v></c>'
            f'<c r="F{r_num}"><v>{cn_lon_s}</v></c>'
            f'<c r="G{r_num}"><v>{bare_x_s}</v></c>'
            f'<c r="H{r_num}"><v>{voucher_num}</v></c>'
            f'<c r="I{r_num}"><v>{mat}</v></c>'
            f"{conc_cell}"
            f'<c r="K{r_num}"><v>{bd}</v></c>'
            f"{stock_cell}"
            f"{uncached}"
            f"{styled_empty}"
            f"</row>"
        )
        rows_xml_parts.append(row_xml)

    cols_block = '<cols><col min="13" max="13" width="12" hidden="1"/></cols>'
    sheet1_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        f"{cols_block}"
        f"<sheetData>{''.join(rows_xml_parts)}</sheetData>"
        "</worksheet>"
    )
    sheet2_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        '<sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>note</t></is></c></row></sheetData>'
        "</worksheet>"
    )

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("xl/workbook.xml", workbook_xml)
        zf.writestr("xl/_rels/workbook.xml.rels", rels_xml)
        zf.writestr("xl/sharedStrings.xml", ss_xml)
        zf.writestr("xl/worksheets/sheet1.xml", sheet1_xml)
        zf.writestr("xl/worksheets/sheet2.xml", sheet2_xml)
    return buf.getvalue(), secret_strings


class TestStructureAndContracts(unittest.TestCase):
    def test_required_files_and_line_budgets(self) -> None:
        for rel_path, max_lines in EXPECTED_LINE_BUDGETS.items():
            full = REPO_ROOT / rel_path
            self.assertTrue(full.is_file(), f"Missing required file: {rel_path}")
            lines = full.read_text(encoding="utf-8").splitlines()
            self.assertGreater(len(lines), 15, f"File unexpectedly short: {rel_path}")
            self.assertLessEqual(
                len(lines),
                max_lines,
                f"{rel_path} has {len(lines)} lines, exceeding budget {max_lines}",
            )
        for tmpl in EXPECTED_TEMPLATES:
            self.assertTrue((REPO_ROOT / tmpl).is_file(), f"Missing template: {tmpl}")
        for top in ("README.md", "CHANGELOG.md", "LICENSE", "agents/openai.yaml", ".github/workflows/ci.yml"):
            self.assertTrue((REPO_ROOT / top).is_file(), f"Missing top-level file: {top}")

    def test_frontmatter_and_trial_policy(self) -> None:
        skill_text = (REPO_ROOT / "SKILL.md").read_text(encoding="utf-8")
        self.assertTrue(skill_text.startswith("---\n"), "SKILL.md must begin with YAML frontmatter")
        end_idx = skill_text.find("\n---\n", 4)
        self.assertGreater(end_idx, 10, "SKILL.md YAML frontmatter closing delimiter missing")
        fm = skill_text[4:end_idx]
        self.assertIn("name: ecology-discovery-promax", fm)
        self.assertIn("v0.1-trial", fm)
        for trigger in ("ecology-discovery-promax", "生态学科学发现ProMax", "科学发现ProMax"):
            self.assertIn(trigger, fm, f"Missing explicit trigger '{trigger}' in SKILL.md frontmatter")

        openai_yaml = (REPO_ROOT / "agents/openai.yaml").read_text(encoding="utf-8")
        self.assertIn("allow_implicit_invocation: false", openai_yaml)
        self.assertIn("v0.1-trial", openai_yaml)

    def test_relative_links_and_module_reachability(self) -> None:
        link_re = re.compile(r"\[[^\]]+\]\((?!https?://|mailto:|#)([^)]+)\)")
        md_files = [REPO_ROOT / "SKILL.md", REPO_ROOT / "README.md"] + sorted(
            (REPO_ROOT / "references").glob("*.md")
        )
        for md in md_files:
            text = md.read_text(encoding="utf-8")
            for raw_target in link_re.findall(text):
                clean = raw_target.split("#", 1)[0].strip()
                if not clean:
                    continue
                resolved = (md.parent / clean).resolve()
                self.assertTrue(
                    resolved.exists(),
                    f"Broken relative link '{raw_target}' in {md.relative_to(REPO_ROOT)}",
                )

        skill_text = (REPO_ROOT / "SKILL.md").read_text(encoding="utf-8")
        for rel_path in EXPECTED_LINE_BUDGETS:
            if rel_path == "SKILL.md":
                continue
            self.assertIn(
                rel_path,
                skill_text,
                f"SKILL.md must reference {rel_path} for progressive on-demand loading",
            )

    def test_vocabularies_and_cross_file_alignment(self) -> None:
        ref01 = (REPO_ROOT / "references/01-constructs-and-data-generation.md").read_text(encoding="utf-8")
        ref13 = (REPO_ROOT / "references/13-reframing-triage-and-decisions.md").read_text(encoding="utf-8")
        q_tmpl = (REPO_ROOT / "templates/research-question.md").read_text(encoding="utf-8")
        skill_text = (REPO_ROOT / "SKILL.md").read_text(encoding="utf-8")
        combined_core = skill_text + "\n" + ref01

        for ds in DATA_STATUSES_11:
            self.assertIn(ds, ref01, f"Data status '{ds}' missing from references/01")
        for es in EVIDENCE_SOURCES_6:
            self.assertIn(es, combined_core, f"Evidence source '{es}' missing from core protocol")
        for ts in TEST_STATUSES_5:
            self.assertIn(ts, combined_core, f"Test status '{ts}' missing from core protocol")
        for tag in ("PRE-DATA", "POST-DATA", "COLD", "PARTIAL", "EXPOSED", "SPARK", "TENSION", "QUESTION", "KEEP"):
            self.assertIn(tag, skill_text, f"Core tag '{tag}' must be visible in SKILL.md")

        for elem_label in (
            "Scientific question",
            "Existing understanding",
            "Knowledge gap",
            "Scientific tension",
            "Novel contribution",
            "Mechanism",
            "Competing explanations",
            "Falsifiable predictions",
            "Available evidence",
            "identifiability verdict",
            "Decisive test",
            "Scientific consequence",
            "Null-result value",
            "Scope",
            "Failure conditions",
        ):
            self.assertIn(elem_label, ref13, f"Element '{elem_label}' missing from references/13")
            self.assertIn(elem_label, q_tmpl, f"Element '{elem_label}' missing from templates/research-question.md")

        ev_path = REPO_ROOT / "templates/evidence-matrix.csv"
        with ev_path.open("r", encoding="utf-8", newline="") as f:
            rows = list(csv.DictReader(f))
        self.assertGreaterEqual(len(rows), 2)
        for row in rows:
            self.assertIn(row["data_status"], DATA_STATUSES_11)
            self.assertIn(row["evidence_source"], EVIDENCE_SOURCES_6)
            self.assertIn(row["test_status"], TEST_STATUSES_5)
        # Verify C2 calculated consumption rate is Derived observation / DERIVED (M4)
        c2 = next(r for r in rows if r["claim_id"] == "C2")
        self.assertEqual(c2["data_status"], "Derived observation")
        self.assertEqual(c2["evidence_source"], "DERIVED")

        handoff = json.loads((REPO_ROOT / "templates/discovery-handoff.json").read_text(encoding="utf-8"))
        for req_key in (
            "schema_version",
            "from",
            "to",
            "hop",
            "max_hops",
            "human_authorized",
            "new_information_since_last_hop",
            "open_after_cold_read",
            "question",
            "estimand",
            "independent_unit",
            "question_origin",
            "exposure_status",
            "evidence",
        ):
            self.assertIn(req_key, handoff, f"Missing '{req_key}' in discovery-handoff.json")
        self.assertTrue(handoff["open_after_cold_read"])
        self.assertEqual(handoff["max_hops"], 2)
        self.assertIn("reproduction_scope", handoff["evidence"][0])
        for banned_key in ("score", "total_score", "acceptance_probability", "target_journal"):
            self.assertNotIn(banned_key, handoff)


class TestTabularProfiler(unittest.TestCase):
    def test_seeded_csv_shortest_soil_closure_sorted_blocks_and_integer_nondup(self) -> None:
        """Verifies shortest closure (sand+silt+clay without trace tn_pct), sorted blocks, integer rounding, and non-collapse of integer columns differing by 1."""
        rng = random.Random(42)
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(
            [
                "plot_id",
                "treatment",
                "sand_pct",
                "silt_pct",
                "clay_pct",
                "tn_pct",
                "soil_ph",
                "soc_pct",
                "gpp_int",
                "gpp_plus_one",
                "nee_int",
                "reco_int",
                "conc_g_kg",
                "bd_g_cm3",
                "stock_mg_ha",
            ]
        )
        for trt_i in range(4):
            for rep_j in range(8):
                pid = f"{trt_i + 1}_{rep_j + 1}"
                sand = round(20.0 + trt_i * 10.0 + rng.uniform(-4.0, 4.0), 2)
                silt = round(35.0 + rng.uniform(-6.0, 6.0), 2)
                clay = round(100.0 - sand - silt, 2)
                tn = round(rng.uniform(0.05, 0.28), 3)  # trace % bounded <0.3 adjacent to clay_pct (m3)
                ph = round(rng.uniform(4.8, 7.6), 2)
                soc = round(rng.uniform(1.2, 8.5), 2)
                gpp_exact = 500.0 + trt_i * 180.0 + rng.uniform(-60.0, 60.0)
                nee_exact = -120.0 + trt_i * 40.0 + rng.uniform(-45.0, 45.0)
                gpp_i = round(gpp_exact)
                gpp_plus1 = gpp_i + (1 if rep_j % 2 == 0 else 0)  # differs by 0..1 (m4: must NOT be marked duplicate)
                nee_i = round(nee_exact)
                reco_i = round(gpp_exact + nee_exact)
                conc = round(rng.uniform(8.0, 45.0), 3)
                bd = round(rng.uniform(0.75, 1.45), 3)
                stock = round(2.0 * conc * bd, 3)
                writer.writerow(
                    [pid, f"T{trt_i}", sand, silt, clay, tn, ph, soc, gpp_i, gpp_plus1, nee_i, reco_i, conc, bd, stock]
                )

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "soil_and_flux.csv"
            raw = buf.getvalue().encode("utf-8")
            p.write_bytes(raw)

            res1 = ptd.profile_table(p)
            res2 = ptd.profile_table(p)
            self.assertEqual(res1, res2)
            self.assertEqual(p.read_bytes(), raw)
            self.assertEqual(res1["status"], "complete")

            dups = [c for c in res1["candidate_structures"] if c["kind"] == "duplicate_numeric_column"]
            self.assertEqual(dups, [], f"Integer column differing by 1 must not be collapsed as duplicate: {dups}")

            closures = [c for c in res1["candidate_structures"] if c["kind"] == "percent_closure"]
            self.assertTrue(
                any(c["columns"] == ["sand_pct", "silt_pct", "clay_pct"] for c in closures),
                f"Expected exact 3-part sand+silt+clay closure without absorbing tn_pct; got {closures}",
            )
            self.assertFalse(
                any("tn_pct" in c["columns"] for c in closures),
                f"Trace tn_pct should not be absorbed into closure: {closures}",
            )

            additives = [c["expression"] for c in res1["candidate_structures"] if c["kind"] == "additive_identity_hint"]
            self.assertTrue(any("reco_int" in expr and "gpp_int" in expr and "nee_int" in expr for expr in additives))
            products = [
                c["expression"]
                for c in res1["candidate_structures"]
                if c["kind"] == "scaled_product_or_ratio_hint"
            ]
            self.assertTrue(any("stock_mg_ha" in expr and "conc_g_kg" in expr and "bd_g_cm3" in expr for expr in products))

    def test_multi_seed_random_csv_zero_false_positives(self) -> None:
        for seed in (101, 202, 303, 404, 505):
            with self.subTest(seed=seed):
                rng = random.Random(seed)
                buf = io.StringIO()
                writer = csv.writer(buf)
                cols = [f"var_{k}" for k in range(1, 10)]
                writer.writerow(cols)
                for _ in range(45):
                    writer.writerow([f"{rng.uniform(2.0, 80.0):.2f}" for _ in cols])
                with tempfile.TemporaryDirectory() as tmp:
                    p = Path(tmp) / f"noise_{seed}.csv"
                    p.write_text(buf.getvalue(), encoding="utf-8")
                    res = ptd.profile_table(p)
                    self.assertEqual(res["candidate_structures"], [])

    def test_xlsx_shared_formulas_hidden_elements_and_extended_coordinate_redaction(self) -> None:
        xlsx_bytes, secret_strings = _build_test_xlsx()
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "study.xlsx"
            p.write_bytes(xlsx_bytes)
            proc = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    str(SCRIPT_PATH),
                    str(p),
                    "--group-col",
                    "grid_cell_id",
                    "--redact",
                    "nest_voucher_id",
                ],
                capture_output=True,
                text=True,
                encoding="utf-8",
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            out_text = proc.stdout

            for secret in secret_strings:
                self.assertNotIn(secret, out_text, f"Leaked sensitive coordinate/redacted value: {secret}")

            data = json.loads(out_text)
            self.assertEqual(data["format"], "xlsx")
            self.assertEqual(data["column_count"], 13, "Empty styled cell N must not create phantom 14th column")
            formula_map = {f["column"]: f for f in data["xlsx_formulas"]}
            # Shared Excel fill-down formula must normalize to 1 pattern, not 2 (M3)
            self.assertEqual(formula_map["stock_mg_ha"]["distinct_normalized_patterns"], 1)

            by_name = {c["name"]: c for c in data["columns"]}
            for coord_col in ("decimalLatitude", "decimalLongitude", "Latitude(°N)", "UTM_E", "东经", "X"):
                self.assertTrue(by_name[coord_col]["coordinate_column_detected"], coord_col)
                self.assertNotIn("numeric_summary", by_name[coord_col])
            self.assertTrue(by_name["nest_voucher_id"]["summary_redacted"])
            self.assertEqual(by_name["grid_mat_c"]["effective_distinct_levels"], 4)
            self.assertTrue(by_name["grid_mat_c"]["group_diagnostics"]["invariant_within_groups"])
            self.assertGreater(by_name["conc_g_kg"]["group_diagnostics"]["max_group_missing_rate"], 0.4)

    def test_heavy_censoring_year_header_override_gbk_and_singleton_groups(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            # 1. Heavily censored column (35% '<0.05' + '-9999' sentinel) must still report unparsed_token_count & warn (M2)
            p_cens = Path(tmp) / "heavily_censored.csv"
            c_rows = [["sample", "no3_mg_l"]]
            for i in range(1, 21):
                if i <= 7:
                    c_rows.append([f"W{i:02d}", "<0.05"])
                elif i <= 9:
                    c_rows.append([f"W{i:02d}", "-9999"])
                else:
                    c_rows.append([f"W{i:02d}", f"{0.12 + i * 0.05:.2f}"])
            buf_c = io.StringIO()
            csv.writer(buf_c).writerows(c_rows)
            p_cens.write_text(buf_c.getvalue(), encoding="utf-8")
            res_cens = ptd.profile_table(p_cens)
            no3_prof = next(c for c in res_cens["columns"] if c["name"] == "no3_mg_l")
            self.assertEqual(no3_prof["inferred_kind"], "mixed_numeric_and_text")
            self.assertEqual(no3_prof["unparsed_token_count"], 7)
            self.assertEqual(no3_prof["suspected_sentinel_count"], 2)
            self.assertTrue(any("censoring" in w for w in res_cens["warnings"]), res_cens["warnings"])

            # 2. Wide table with year headers 'site,2015..2024': auto mode protects numeric row 1, explicit --header-row 1 trusts user (m5)
            p_wide = Path(tmp) / "wide_years.csv"
            p_wide.write_text(
                "site,2015,2016,2017,2018,2019\nPlotA,12.1,13.4,11.9,14.0,15.2\nPlotB,10.5,11.2,10.8,12.3,13.1\n",
                encoding="utf-8",
            )
            res_auto = ptd.profile_table(p_wide)
            self.assertEqual(res_auto["columns"][0]["name"], "col_1")
            res_explicit = ptd.profile_table(p_wide, header_row=1)
            self.assertEqual([c["name"] for c in res_explicit["columns"]], ["site", "2015", "2016", "2017", "2018", "2019"])

            # 3. GB18030 Chinese CSV + singleton groups
            p_gbk = Path(tmp) / "station_cn.csv"
            rows = [["样地", "硝态氮", "铵态氮", "总无机氮"]]
            for i in range(1, 26):
                no3 = round(1.5 + i * 0.3, 2)
                nh4 = round(0.8 + (i % 5) * 0.4, 2)
                rows.append([f"S{i:02d}", f"{no3:.2f}", f"{nh4:.2f}", f"{no3 + nh4:.2f}"])
            buf = io.StringIO()
            csv.writer(buf).writerows(rows)
            p_gbk.write_bytes(buf.getvalue().encode("gb18030"))
            res_gbk = ptd.profile_table(p_gbk, group_col="样地")
            by_name = {c["name"]: c for c in res_gbk["columns"]}
            self.assertIsNone(by_name["硝态氮"]["group_diagnostics"]["invariant_within_groups"])
            self.assertTrue(any("总无机氮" in c["expression"] for c in res_gbk["candidate_structures"]))

    def test_sparse_merged_chemistry_and_diurnal_cycle_relations(self) -> None:
        """Verifies R3-1: sparse 50/9600 merged chemistry rows and sparse non-zero storm pulses do not hide product identities."""
        rng = random.Random(2026)
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(["half_hour_idx", "par", "lue", "gpp", "conc", "bd", "stock", "q_pulse", "c_pulse", "load_pulse"])
        # 9,600 rows: conc/bd/stock are non-missing on 50 rows; q_pulse/c_pulse/load_pulse are non-missing everywhere but non-zero on only 45 storm rows!
        chem_rows = set(rng.sample(range(9600), 50))
        storm_rows = set(rng.sample(range(9600), 45))
        for r in range(9600):
            slot = r % 48
            if 14 <= slot <= 34:
                par = round(rng.uniform(200.0, 1600.0), 2)
                lue = round(rng.uniform(0.012, 0.038), 4)
                gpp = round(0.05 * par * lue, 4)
            else:
                par, lue, gpp = 0.0, 0.0, 0.0
            if r in storm_rows:
                qp = round(rng.uniform(5.0, 40.0), 3)
                cp = round(rng.uniform(1.2, 8.5), 3)
                lp = round(0.0864 * qp * cp, 4)
            else:
                qp, cp, lp = 0.0, 0.0, 0.0
            if r in chem_rows:
                conc = round(rng.uniform(10.0, 40.0), 3)
                bd = round(rng.uniform(0.8, 1.4), 3)
                stock = round(2.5 * conc * bd, 3)
                writer.writerow([r, par, lue, gpp, conc, bd, stock, qp, cp, lp])
            else:
                writer.writerow([r, par, lue, gpp, "", "", "", qp, cp, lp])

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "sparse_diurnal.csv"
            p.write_text(buf.getvalue(), encoding="utf-8")
            res = ptd.profile_table(p)
            exprs = [
                c["expression"]
                for c in res["candidate_structures"]
                if c["kind"] == "scaled_product_or_ratio_hint"
            ]
            self.assertTrue(any("stock" in e and "conc" in e and "bd" in e for e in exprs), exprs)
            self.assertTrue(any("gpp" in e and "par" in e and "lue" in e for e in exprs), exprs)
            self.assertTrue(any("load_pulse" in e and "q_pulse" in e and "c_pulse" in e for e in exprs), exprs)

    def test_no_network_imports_in_scripts(self) -> None:
        banned = re.compile(r"\b(urllib|http\.client|socket|requests|httpx|aiohttp|ftplib)\b")
        banned_ast_roots = {
            "urllib",
            "http",
            "socket",
            "ssl",
            "requests",
            "httpx",
            "aiohttp",
            "ftplib",
            "xmlrpc",
            "websocket",
            "websockets",
        }
        http_transport_found = False
        for py in (REPO_ROOT / "scripts").rglob("*.py"):
            if py.name == "http_transport.py" and py.parent.name == "discovery_orchestrator":
                http_transport_found = True
                continue
            src = py.read_text(encoding="utf-8")
            rel = py.relative_to(REPO_ROOT)
            self.assertIsNone(
                banned.search(src),
                f"Forbidden network module reference in {rel}",
            )
            tree = ast.parse(src, filename=str(rel))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        root = alias.name.split(".", 1)[0]
                        self.assertNotIn(root, banned_ast_roots, f"Forbidden AST import '{alias.name}' in {rel}")
                elif isinstance(node, ast.ImportFrom):
                    if node.level == 0 and node.module:
                        root = node.module.split(".", 1)[0]
                        self.assertNotIn(root, banned_ast_roots, f"Forbidden AST from-import '{node.module}' in {rel}")
        self.assertTrue(
            http_transport_found,
            "Missing required single network firewall module scripts/discovery_orchestrator/http_transport.py",
        )
        from discovery_orchestrator import http_transport

        for non_loopback_url in (
            "http://example.com/health",
            "https://example.org/api",
            "http://localhost:8766/health",
            "http://192.168.1.1:8766/health",
            "http://0.0.0.0:8766/health",
            "http://127.0.0.1.example.com:8766/health",
            "ftp://example.com/resource",
        ):
            with self.subTest(url=non_loopback_url):
                with self.assertRaises(ValueError):
                    http_transport.check_agora_health(non_loopback_url, timeout_s=0.2)


class TestRepositoryPrivacyHygiene(unittest.TestCase):
    def test_no_private_paths_credentials_or_internal_files(self) -> None:
        forbidden_files = {
            "design_gemini.md",
            "design_claude.md",
            "design_codex.md",
            "ARCHITECTURE_DECISIONS.md",
            "ORCHESTRATION_DECISIONS.md",
            "ORCHESTRATION_SPEC.md",
            "CLI_CAPABILITIES_PROBE.md",
            "CONTRACT_PROBE_P1_P9.md",
            "design_orchestration_gemini.md",
            "design_orchestration_claude.md",
            "critique_orch_gemini_on_claude.md",
            "critique_orch_claude_on_gemini.md",
            "critique_gemini_on_claude.md",
            "critique_claude_on_gemini.md",
            "codex_absence_record.md",
            "PROJECT_SPEC.md",
        }
        patterns = [
            re.compile(r"[A-Za-z]:\\Users\\[A-Za-z0-9_.-]+", re.IGNORECASE),
            re.compile(r"/(?:Users|home)/[A-Za-z0-9_.-]+/"),
            re.compile(r"\b(?:ghp|gho|github_pat)_[A-Za-z0-9_]{16,}\b"),
            re.compile(r"\bsk-[A-Za-z0-9_-]{20,}\b"),
            re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"),
        ]

        for path in REPO_ROOT.rglob("*"):
            if ".git" in path.parts or "__pycache__" in path.parts:
                continue
            if path.is_file():
                self.assertNotIn(path.name, forbidden_files, f"Internal file leaked into repo: {path.name}")
                text = path.read_text(encoding="utf-8", errors="replace")
                rel = str(path.relative_to(REPO_ROOT))
                if path.resolve() != Path(__file__).resolve():
                    for pat in patterns:
                        m = pat.search(text)
                        self.assertIsNone(
                            m,
                            f"Privacy pattern '{pat.pattern}' matched in {rel}: {m.group(0) if m else ''}",
                        )

    def test_env_supplied_private_terms_zero_hits(self) -> None:
        extra_terms_raw = os.environ.get("ECO_DISCOVERY_PRIVATE_TERMS", "").strip()
        if not extra_terms_raw:
            self.skipTest("ECO_DISCOVERY_PRIVATE_TERMS not set in environment; external wordlist check skipped.")
        extra_terms = [t.strip() for t in extra_terms_raw.split("|") if t.strip()]
        for path in REPO_ROOT.rglob("*"):
            if ".git" in path.parts or "__pycache__" in path.parts or not path.is_file():
                continue
            text = path.read_text(encoding="utf-8", errors="replace").lower()
            rel = str(path.relative_to(REPO_ROOT))
            for term in extra_terms:
                self.assertNotIn(term.lower(), text, f"Env-supplied private term matched in {rel}")


if __name__ == "__main__":
    unittest.main()
