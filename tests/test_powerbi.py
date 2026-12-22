import csv
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))
from operations_cost_intelligence.errors import PowerBIError
from operations_cost_intelligence.powerbi import (
    MEASURES, VISUALS, build, build_star, main, mirror_metrics,
    validate_report, validate_star)
from operations_cost_intelligence.sources import generation_mix
from operations_cost_intelligence.errors import SourceError

# Tiny labelled test fixtures only, never presented as project data.
HOURLY = [
    {"hour_start": "2026-12-01 00:00:00", "actual_intensity": "100",
     "forecast_intensity": "110", "cost_index": "1.0", "temperature_c": "5",
     "wind_kmh": "10", "precipitation_mm": "0"},
    {"hour_start": "2026-12-01 01:00:00", "actual_intensity": "",
     "forecast_intensity": "120", "cost_index": "", "temperature_c": "6",
     "wind_kmh": "12", "precipitation_mm": "0"},
    {"hour_start": "2026-12-03 00:00:00", "actual_intensity": "300",
     "forecast_intensity": "280", "cost_index": "3.0", "temperature_c": "4",
     "wind_kmh": "8", "precipitation_mm": "1"},
]
MIX = [
    {"period_start": "2026-12-01T00:00Z", "fuel": "wind", "perc": "60"},
    {"period_start": "2026-12-01T00:00Z", "fuel": "gas", "perc": "40"},
    {"period_start": "2026-12-01T00:30Z", "fuel": "wind", "perc": "50"},
    {"period_start": "2026-12-01T00:30Z", "fuel": "gas", "perc": "50"},
]


class StarSchema(unittest.TestCase):
    def test_star_keys_and_contiguous_dates(self):
        star = build_star(HOURLY, MIX)
        self.assertEqual(len(star["DimDate"]), 3)  # gap day filled
        self.assertEqual(len(star["DimTime"]), 24)
        self.assertEqual(len(star["DimFuel"]), 2)
        self.assertTrue(validate_star(star))

    def test_mirror_metrics_skip_blanks(self):
        metrics = mirror_metrics(build_star(HOURLY, MIX))
        self.assertEqual(metrics["avg_actual_intensity"], 200.0)
        self.assertEqual(metrics["forecast_mae"], 15.0)
        self.assertEqual(metrics["hours_with_actual"], 2)
        self.assertEqual(metrics["renewable_share_pct"], 55.0)
        self.assertEqual(metrics["wind_share_pct"], 55.0)

    def test_mix_not_summing_to_100_fails(self):
        bad = [dict(MIX[0], perc="10"), MIX[1]]
        with self.assertRaises(PowerBIError):
            build_star(HOURLY, bad)

    def test_non_numeric_fails_loudly(self):
        bad = [dict(HOURLY[0], actual_intensity="high")]
        with self.assertRaises(PowerBIError):
            build_star(bad, MIX)


class ModelFiles(unittest.TestCase):
    def _outputs(self, root):
        out = Path(root) / "outputs"
        out.mkdir()
        for name, rows in [("hourly_cost.csv", HOURLY),
                           ("generation_mix.csv", MIX)]:
            with open(out / name, "w", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
                writer.writeheader()
                writer.writerows(rows)
        (out / "summary.json").write_text(json.dumps(
            {"retrieved_at_utc": "fixture", "sources": {}}))
        return out

    def test_build_writes_pbip_tmdl_dax_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            outputs = self._outputs(tmp)
            manifest = build(outputs_dir=outputs, out_dir=Path(tmp) / "powerbi")
            root = Path(tmp) / "powerbi"
            self.assertTrue((root / "OperationsCostIntelligence.pbip").exists())
            model = root / "OperationsCostIntelligence.SemanticModel" / "definition"
            for table in ("DimDate", "DimTime", "DimFuel", "FactHourly",
                          "FactGenerationMix", "_Measures"):
                text = (model / "tables" / f"{table}.tmdl").read_text()
                self.assertIn(f"table {table}", text)
            relationships = (model / "relationships.tmdl").read_text()
            self.assertEqual(relationships.count("relationship "), 5)
            dax = (root / "measures.dax").read_text()
            for name, _, _, _ in MEASURES:
                self.assertIn(name, dax)
            self.assertEqual(manifest["row_counts"]["FactGenerationMix"], 4)
            self.assertIn("Not opened in Power BI Desktop",
                          manifest["honest_limit"])
            json.loads((root / "OperationsCostIntelligence.pbip").read_text())

    def test_build_writes_overview_visuals_within_page(self):
        with tempfile.TemporaryDirectory() as tmp:
            outputs = self._outputs(tmp)
            manifest = build(outputs_dir=outputs, out_dir=Path(tmp) / "powerbi")
            report = (Path(tmp) / "powerbi"
                      / "OperationsCostIntelligence.Report" / "definition")
            version = json.loads((report / "version.json").read_text())
            self.assertEqual(version["version"], "2.0.0")
            visual_files = sorted(
                (report / "pages" / "Overview" / "visuals").glob(
                    "*/visual.json"))
            self.assertEqual(len(visual_files), len(VISUALS))
            self.assertEqual(len(manifest["visuals"]), len(VISUALS))
            types = []
            for path in visual_files:
                visual = json.loads(path.read_text())
                types.append(visual["visual"]["visualType"])
                pos = visual["position"]
                self.assertGreaterEqual(pos["x"], 0)
                self.assertGreaterEqual(pos["y"], 0)
                self.assertLessEqual(pos["x"] + pos["width"], 1280)
                self.assertLessEqual(pos["y"] + pos["height"], 720)
                self.assertTrue(
                    visual["visual"]["query"]["queryState"])
            self.assertEqual(types.count("card"), 4)
            self.assertIn("lineChart", types)
            self.assertIn("clusteredBarChart", types)
            self.assertIn("clusteredColumnChart", types)
            self.assertIn("tableEx", types)
            self.assertTrue(validate_report(report.parent))

    def test_validate_report_rejects_unknown_field(self):
        with tempfile.TemporaryDirectory() as tmp:
            outputs = self._outputs(tmp)
            build(outputs_dir=outputs, out_dir=Path(tmp) / "powerbi")
            report = (Path(tmp) / "powerbi"
                      / "OperationsCostIntelligence.Report")
            visual_path = next((report / "definition" / "pages" / "Overview"
                                / "visuals").glob("*/visual.json"))
            visual = json.loads(visual_path.read_text())
            role = next(iter(visual["visual"]["query"]["queryState"].values()))
            role["projections"][0]["field"] = {"Measure": {
                "Expression": {"SourceRef": {"Entity": "_Measures"}},
                "Property": "No Such Measure"}}
            visual_path.write_text(json.dumps(visual))
            with self.assertRaises(PowerBIError):
                validate_report(report)

    def test_missing_outputs_fail_loudly(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(PowerBIError):
                build(outputs_dir=tmp, out_dir=Path(tmp) / "powerbi")
            self.assertEqual(main(["--outputs", tmp, "--out", tmp]), 1)


class GenerationMixSource(unittest.TestCase):
    def test_ranged_payload_parsed(self):
        payload = {"data": [{"from": "2026-12-01T00:00Z", "generationmix": [
            {"fuel": "wind", "perc": 55.0}]}]}
        rows, url = generation_mix(fetch=lambda u: payload)
        self.assertEqual(rows[0]["fuel"], "wind")
        self.assertIn("/generation/", url)

    def test_empty_payload_is_schema_drift(self):
        with self.assertRaises(SourceError):
            generation_mix(fetch=lambda u: {})


if __name__ == "__main__":
    unittest.main()
