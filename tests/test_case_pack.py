import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))
from operations_cost_intelligence.case_pack import (
    build_case, render_markdown, run_case)
from operations_cost_intelligence.errors import AnalysisError


def fixture():
    """Tiny labelled test fixture only, never presented as project data.

    Two days of half-hourly rows: hours 0-3 at 50 gCO2/kWh, hours 16-19
    at 250, everything else 150. Forecast is actual plus 10 throughout,
    so MAE and bias are both exactly 10. One final period is unsettled.
    """
    carbon = []
    for day in (1, 2):
        for half in range(48):
            hour = half // 2
            actual = 50 if hour < 4 else 250 if 16 <= hour < 20 else 150
            carbon.append({
                "period_start": f"2026-12-{day:02d}T{hour:02d}:"
                                f"{(half % 2) * 30:02d}Z",
                "period_end": f"2026-12-{day:02d}T{hour:02d}:"
                              f"{(half % 2) * 30:02d}Z",
                "forecast_intensity": actual + 10,
                "actual_intensity": actual,
                "intensity_index": "low" if actual == 50 else
                                   "high" if actual == 250 else "moderate",
            })
    carbon[-1]["actual_intensity"] = None  # unsettled period
    weather = [{"hour_start": f"2026-12-{day:02d}T{hour:02d}:00Z",
                "temperature_c": 5.0,
                "wind_kmh": 35.0 if hour < 4 else 5.0,
                "precipitation_mm": 0.0}
               for day in (1, 2) for hour in range(24)]
    mix = [{"period_start": "2026-12-01T00:00Z", "fuel": "wind",
            "perc": 60.0},
           {"period_start": "2026-12-01T00:00Z", "fuel": "gas",
            "perc": 40.0}]
    return carbon, weather, mix


SOURCES = {"carbon": "fixture-carbon", "generation_mix": "fixture-mix",
           "weather": "fixture-weather"}


class BuildCase(unittest.TestCase):
    def setUp(self):
        carbon, weather, mix = fixture()
        self.case = build_case(carbon, weather, mix,
                               "2026-12-20T00:00:00+00:00", SOURCES)

    def test_overall_and_forecast_error(self):
        self.assertEqual(self.case["rows"]["settled_periods"], 95)
        self.assertEqual(self.case["rows"]["unsettled_periods"], 1)
        self.assertEqual(self.case["overall"]["forecast_mae"], 10.0)
        self.assertEqual(self.case["overall"]["forecast_bias"], 10.0)
        self.assertEqual(self.case["overall"]["min_actual"], 50)
        self.assertEqual(self.case["overall"]["max_actual"], 250)

    def test_windows_and_quantified_impact(self):
        impact = self.case["impact"]
        self.assertEqual(impact["best_window"]["start_hour"], 0)
        self.assertEqual(impact["best_window"]["avg_actual_intensity"], 50.0)
        self.assertEqual(impact["worst_window"]["start_hour"], 16)
        self.assertEqual(impact["worst_window"]["avg_actual_intensity"], 250.0)
        self.assertEqual(impact["intensity_delta_gco2_per_kwh"], 200.0)
        # 200 gCO2/kWh over 1000 kWh is 200 kg CO2.
        self.assertEqual(impact["kg_co2_saved_per_mwh_shifted"], 200.0)
        self.assertEqual(impact["pct_below_worst_window"], 80.0)
        self.assertEqual(impact["tonnes_co2_per_year_if_daily"], 73.0)
        self.assertIn("Hypothetical", impact["scenario"])

    def test_wind_bands_and_fuel_shares(self):
        bands = {r["wind_band"]: r for r in self.case["by_wind_band"]}
        self.assertEqual(bands["30 km/h and above"]["avg_actual"], 50.0)
        # Calm hours mix 150 and 250 gCO2/kWh; 13450 / 79 periods.
        self.assertEqual(bands["under 10 km/h"]["avg_actual"], 170.25)
        fuels = self.case["generation_mix_by_fuel"]
        self.assertEqual(fuels[0], {"fuel": "wind", "avg_share_pct": 60.0,
                                    "periods": 1})

    def test_weather_timestamps_with_seconds_still_join(self):
        # Live Open-Meteo hours arrive as '...T03:00:00Z' with seconds
        # while carbon periods are '...T03:30Z'. The first live run
        # matched nothing; this pins the hour-grain join key.
        carbon, weather, mix = fixture()
        for row in weather:
            row["hour_start"] = row["hour_start"].replace(":00Z", ":00:00Z")
        case = build_case(carbon, weather, mix, "t", SOURCES)
        self.assertEqual(case["rows"]["periods_without_weather_match"], 0)
        bands = {r["wind_band"] for r in case["by_wind_band"]}
        self.assertNotIn("unknown", bands)

    def test_weather_join_matching_nothing_raises(self):
        carbon, weather, mix = fixture()
        for row in weather:
            row["hour_start"] = "1999-01-01T00:00:00Z"
        with self.assertRaises(AnalysisError):
            build_case(carbon, weather, mix, "t", SOURCES)

    def test_empty_window_raises(self):
        carbon, weather, mix = fixture()
        for row in carbon:
            row["actual_intensity"] = None
        with self.assertRaises(AnalysisError):
            build_case(carbon, weather, mix, "t", SOURCES)


class RenderAndRun(unittest.TestCase):
    def test_markdown_structure_and_truthful_framing(self):
        carbon, weather, mix = fixture()
        case = build_case(carbon, weather, mix,
                          "2026-12-20T00:00:00+00:00", SOURCES)
        text = render_markdown(case)
        for heading in ("## 1. Problem statement", "## 2. Hypothesis tree",
                        "## 3. MECE issue tree", "## 4. Analysis plan",
                        "## 5. Recommendation", "## 6. Risks and next steps",
                        "## Error analysis"):
            self.assertIn(heading, text)
        self.assertIn("No client, no consultancy affiliation", text)
        self.assertIn("Not Apache Spark, not PySpark", text)
        self.assertIn("200.0 kg CO2 per MWh", text)
        self.assertIn("fixture-carbon", text)
        # Normal hyphen only: no em or en dash anywhere in the pack.
        self.assertNotIn("\u2014", text)
        self.assertNotIn("\u2013", text)

    def test_run_case_writes_json_and_doc_from_fetchers(self):
        carbon, weather, mix = fixture()
        fetchers = {"carbon": lambda: (carbon, "fixture-carbon"),
                    "mix": lambda: (mix, "fixture-mix"),
                    "weather": lambda: (weather, "fixture-weather")}
        with tempfile.TemporaryDirectory() as tmp:
            doc = Path(tmp) / "docs" / "case.md"
            case = run_case(out_dir=tmp, doc_path=doc, fetchers=fetchers)
            saved = json.loads((Path(tmp) / "case_pack.json").read_text())
            self.assertEqual(saved["impact"]["kg_co2_saved_per_mwh_shifted"],
                             case["impact"]["kg_co2_saved_per_mwh_shifted"])
            self.assertTrue(doc.exists())
            self.assertIn("retrieved_at_utc", saved)


if __name__ == "__main__":
    unittest.main()
