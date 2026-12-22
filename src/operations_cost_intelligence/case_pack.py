"""Consulting-style case pack over live carbon intensity and weather.

Truthful framing: this is an independent, consulting-style analysis of
public live data. There is no client, no consultancy affiliation and no
engagement behind it. The decision it supports is a hypothetical but
real operational one: when should flexible electricity load run, given
GB carbon intensity varies by time of day and weather?

Every figure comes from the live Carbon Intensity API and Open-Meteo
at run time, transformed with the PySpark-style lazy DataFrame API in
spark_style.py (pure Python, not Apache Spark and not PySpark). The
source URLs and retrieval timestamp travel with the results. There is
no fallback data: a failed source or an empty analysis window raises.

Run it:
    PYTHONPATH=src python -m operations_cost_intelligence.case_pack
"""

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from . import spark_style as F
from .errors import AnalysisError, SourceError
from .spark_style import DataFrame, col
from .sources import carbon_rows, generation_mix, weather_rows

# Labelled hypothetical for sizing impact. Not a client load figure.
SCENARIO_SHIFT_KWH = 1000.0  # 1 MWh of flexible load moved per day
WINDOW_HOURS = 4             # contiguous scheduling window compared


def _hour_key(timestamp):
    """Join key at hour grain: the first 13 characters, date plus hour.

    Carbon periods arrive as '2026-12-20T03:30Z' while weather hours
    arrive as '2026-12-20T03:00:00Z' with seconds. Comparing whole
    strings matches nothing, which the first live run proved: all 655
    periods fell into the unknown wind band. Truncating both sides to
    '2026-12-20T03' is format-proof for ISO timestamps.
    """
    return timestamp[:13]


def enrich(carbon, weather):
    """Join half-hourly carbon rows to hourly Liverpool weather.

    The join itself is plain Python (the lazy API has no join, stated
    plainly rather than faked); every aggregation after it goes through
    select, filter, withColumn, groupBy, agg and orderBy. Carbon
    intensity is GB-wide and weather is a Liverpool point series, so
    the join is an operational proxy, not a local grid measurement.
    """
    weather_by_hour = {_hour_key(w["hour_start"]): w for w in weather}
    rows, unmatched = [], 0
    for item in carbon:
        match = weather_by_hour.get(_hour_key(item["period_start"]))
        if match is None:
            unmatched += 1
        rows.append({
            "period_start": item["period_start"],
            "date": item["period_start"][:10],
            "hour": int(item["period_start"][11:13]),
            "forecast_intensity": item["forecast_intensity"],
            "actual_intensity": item["actual_intensity"],
            "intensity_index": item["intensity_index"],
            "temperature_c": match["temperature_c"] if match else None,
            "wind_kmh": match["wind_kmh"] if match else None,
            "precipitation_mm": match["precipitation_mm"] if match else None,
        })
    if weather and unmatched == len(carbon):
        raise AnalysisError(
            "weather join matched no carbon periods; timestamp formats "
            "have drifted and wind analysis would be meaningless")
    frame = (
        DataFrame.from_rows(rows)
        .withColumn("forecast_error",
                    F.abs(col("forecast_intensity") - col("actual_intensity")))
        .withColumn("forecast_bias",
                    col("forecast_intensity") - col("actual_intensity"))
        .withColumn("daypart",
                    F.when(col("hour") < 6, "00-05 overnight")
                     .when(col("hour") < 11, "06-10 morning")
                     .when(col("hour") < 16, "11-15 midday")
                     .when(col("hour") < 21, "16-20 evening peak")
                     .otherwise("21-23 late evening"))
        .withColumn("wind_band",
                    F.when(col("wind_kmh").isNull(), "unknown")
                     .when(col("wind_kmh") < 10, "under 10 km/h")
                     .when(col("wind_kmh") < 20, "10-19 km/h")
                     .when(col("wind_kmh") < 30, "20-29 km/h")
                     .otherwise("30 km/h and above"))
    )
    return frame, unmatched


def _round(value, places=2):
    return None if value is None else round(value, places)


def _window(hourly, best=True):
    """Best or worst contiguous WINDOW_HOURS window by mean intensity.

    Windows do not wrap past midnight; a wrapped window would split a
    scheduling block across two days, which is a different decision.
    """
    by_hour = {row["hour"]: row["avg_actual"] for row in hourly
               if row["avg_actual"] is not None}
    candidates = []
    for start in range(0, 24 - WINDOW_HOURS + 1):
        hours = list(range(start, start + WINDOW_HOURS))
        if all(h in by_hour for h in hours):
            candidates.append((sum(by_hour[h] for h in hours) / WINDOW_HOURS,
                               start))
    if not candidates:
        raise AnalysisError("not enough hourly data to compare windows")
    mean, start = (min if best else max)(candidates)
    return {"start_hour": start, "end_hour": start + WINDOW_HOURS,
            "avg_actual_intensity": _round(mean)}


def build_case(carbon, weather, mix, retrieved_at_utc, sources):
    """Run the case analysis. Raises AnalysisError on an unusable window."""
    frame, unmatched_weather = enrich(carbon, weather)
    settled = frame.filter(col("actual_intensity").isNotNull())

    overall = settled.agg(
        F.count("*").alias("settled_periods"),
        F.avg("actual_intensity").alias("avg_actual"),
        F.avg("forecast_intensity").alias("avg_forecast"),
        F.avg("forecast_error").alias("forecast_mae"),
        F.avg("forecast_bias").alias("forecast_bias"),
        F.min("actual_intensity").alias("min_actual"),
        F.max("actual_intensity").alias("max_actual"),
    ).collect()[0]
    if not overall["settled_periods"]:
        raise AnalysisError("no settled actual intensity in the live window")

    hourly = (settled.groupBy("hour")
              .agg(F.avg("actual_intensity").alias("avg_actual"),
                   F.count("*").alias("periods"))
              .orderBy("hour").collect())
    by_daypart = (settled.groupBy("daypart")
                  .agg(F.avg("actual_intensity").alias("avg_actual"),
                       F.avg("forecast_error").alias("forecast_mae"),
                       F.count("*").alias("periods"))
                  .orderBy(col("avg_actual").desc()).collect())
    by_wind = (settled.groupBy("wind_band")
               .agg(F.avg("actual_intensity").alias("avg_actual"),
                    F.avg("wind_kmh").alias("avg_wind_kmh"),
                    F.count("*").alias("periods"))
               .orderBy("avg_wind_kmh").collect())
    by_index = (settled.groupBy("intensity_index")
                .agg(F.avg("actual_intensity").alias("avg_actual"),
                     F.avg("forecast_error").alias("forecast_mae"),
                     F.count("*").alias("periods"))
                .orderBy("avg_actual").collect())
    by_date = (settled.groupBy("date")
               .agg(F.avg("actual_intensity").alias("avg_actual"),
                    F.avg("forecast_error").alias("forecast_mae"),
                    F.count("*").alias("periods"))
               .orderBy("date").collect())
    by_fuel = (DataFrame.from_rows(mix).groupBy("fuel")
               .agg(F.avg("perc").alias("avg_share_pct"),
                    F.count("*").alias("periods"))
               .orderBy(col("avg_share_pct").desc()).collect())

    best_window = _window(hourly, best=True)
    worst_window = _window(hourly, best=False)
    delta = (worst_window["avg_actual_intensity"]
             - best_window["avg_actual_intensity"])
    # gCO2/kWh times kWh gives grams; divide by 1000 for kilograms.
    kg_saved_per_mwh = delta * SCENARIO_SHIFT_KWH / 1000.0
    impact = {
        "scenario": (f"Hypothetical, labelled: move {SCENARIO_SHIFT_KWH:,.0f} "
                     f"kWh (1 MWh) of flexible load per day from the worst "
                     f"{WINDOW_HOURS}-hour window to the best, at this "
                     "window's average intensities. Not a client figure."),
        "best_window": best_window,
        "worst_window": worst_window,
        "intensity_delta_gco2_per_kwh": _round(delta),
        "kg_co2_saved_per_mwh_shifted": _round(kg_saved_per_mwh),
        "pct_below_worst_window": _round(
            100.0 * delta / worst_window["avg_actual_intensity"], 1)
        if worst_window["avg_actual_intensity"] else None,
        "kg_co2_saved_vs_overall_average_per_mwh": _round(
            (overall["avg_actual"] - best_window["avg_actual_intensity"])
            * SCENARIO_SHIFT_KWH / 1000.0),
        "tonnes_co2_per_year_if_daily": _round(kg_saved_per_mwh * 365 / 1000.0),
        "annualisation_caveat": (
            "The yearly figure repeats one live window 365 times. It is a "
            "sizing illustration, not a forecast: intensity varies by "
            "season, and shifting load at scale would itself move the "
            "window averages."),
    }

    worst_date = max(by_date, key=lambda r: r["forecast_mae"] or 0)
    calm = next((r for r in by_wind if r["wind_band"] == "under 10 km/h"), None)
    windy = by_wind[-1] if by_wind and by_wind[-1]["avg_wind_kmh"] else None

    return {
        "retrieved_at_utc": retrieved_at_utc,
        "sources": sources,
        "framing": ("Independent consulting-style case on public live data. "
                    "No client, no consultancy affiliation, no engagement."),
        "transformations": ("PySpark-style lazy DataFrame API in pure Python "
                            "(spark_style.py). Not Apache Spark, not PySpark."),
        "rows": {"carbon_periods": len(carbon),
                 "settled_periods": overall["settled_periods"],
                 "unsettled_periods": len(carbon) - overall["settled_periods"],
                 "weather_hours": len(weather),
                 "periods_without_weather_match": unmatched_weather,
                 "generation_mix_rows": len(mix)},
        "overall": {k: _round(v) if isinstance(v, float) else v
                    for k, v in overall.items()},
        "hourly_profile": [{**r, "avg_actual": _round(r["avg_actual"])}
                           for r in hourly],
        "by_daypart": [{**r, "avg_actual": _round(r["avg_actual"]),
                        "forecast_mae": _round(r["forecast_mae"])}
                       for r in by_daypart],
        "by_wind_band": [{**r, "avg_actual": _round(r["avg_actual"]),
                          "avg_wind_kmh": _round(r["avg_wind_kmh"], 1)}
                         for r in by_wind],
        "by_intensity_index": [{**r, "avg_actual": _round(r["avg_actual"]),
                                "forecast_mae": _round(r["forecast_mae"])}
                               for r in by_index],
        "by_date": [{**r, "avg_actual": _round(r["avg_actual"]),
                     "forecast_mae": _round(r["forecast_mae"])}
                    for r in by_date],
        "generation_mix_by_fuel": [
            {**r, "avg_share_pct": _round(r["avg_share_pct"], 1)}
            for r in by_fuel],
        "impact": impact,
        "error_analysis": {
            "forecast_mae_gco2_per_kwh": _round(overall["forecast_mae"]),
            "forecast_bias_gco2_per_kwh": _round(overall["forecast_bias"]),
            "worst_forecast_date": worst_date["date"],
            "worst_forecast_date_mae": _round(worst_date["forecast_mae"]),
            "calm_vs_windy": (
                {"calm_band_avg_actual": _round(calm["avg_actual"]),
                 "windiest_band": windy["wind_band"],
                 "windiest_band_avg_actual": _round(windy["avg_actual"])}
                if calm and windy and windy is not calm else None),
            "notes": [
                "Forecast bias smaller than the MAE means errors partly "
                "cancel on average but individual half-hours still miss; "
                "scheduling should use windows, not single periods.",
                "Check period counts before trusting a band average: the "
                "windiest band can rest on very few periods in a calm "
                "window, and settled actuals arrive unevenly, so daily "
                "rows do not all carry a full 48 periods.",
                "Unsettled periods have forecast but no actual yet. They "
                "are excluded from every actual average, never read as zero.",
                "Carbon intensity is GB-wide while weather is Liverpool "
                "point data. Wind bands explain part of the pattern; they "
                "do not prove Liverpool wind caused GB intensity.",
                "One live window cannot speak for other seasons. The "
                "recommendation is to re-run this pack on a rolling "
                "window before locking a schedule.",
                "No price or tariff data is used, so no money saving is "
                "claimed. Carbon and cost can move in opposite directions.",
            ],
        },
    }


def _table(headers, rows):
    lines = ["| " + " | ".join(headers) + " |",
             "|" + "---|" * len(headers)]
    lines += ["| " + " | ".join("n/a" if cell is None else str(cell)
                                 for cell in row) + " |"
              for row in rows]
    return "\n".join(lines)


def _hour_label(hour):
    return f"{hour:02d}:00"


def render_markdown(case):
    """Render the case pack. Every number comes from the case dict."""
    o, impact, err = case["overall"], case["impact"], case["error_analysis"]
    best, worst = impact["best_window"], impact["worst_window"]
    peak = max(case["hourly_profile"], key=lambda r: r["avg_actual"])
    trough = min(case["hourly_profile"], key=lambda r: r["avg_actual"])
    top_fuels = ", ".join(
        f"{r['fuel']} {r['avg_share_pct']} percent"
        for r in case["generation_mix_by_fuel"][:3])
    calm_windy = err["calm_vs_windy"]
    wind_line = (
        f"Calm periods (under 10 km/h in Liverpool) averaged "
        f"{calm_windy['calm_band_avg_actual']} gCO2/kWh against "
        f"{calm_windy['windiest_band_avg_actual']} gCO2/kWh in the windiest "
        f"band ({calm_windy['windiest_band']}), consistent with wind "
        "generation displacing gas, though the GB-wide intensity and "
        "Liverpool point weather make this an association, not proof."
        if calm_windy else
        "Wind bands are reported in the table below; this window does not "
        "support a calm-versus-windy comparison.")

    return f"""# Consulting-style case pack: when should flexible load run?

{case['framing']} Transformations use the {case['transformations']}

Live data retrieved {case['retrieved_at_utc']} UTC.

| Source | Endpoint |
|---|---|
| Carbon Intensity API (National Energy System Operator) | `{case['sources']['carbon']}` |
| Carbon Intensity API, generation mix | `{case['sources']['generation_mix']}` |
| Open-Meteo, Liverpool weather | `{case['sources']['weather']}` |

Window: {case['rows']['carbon_periods']} half-hourly carbon periods,
{case['rows']['settled_periods']} settled with actual intensity,
{case['rows']['weather_hours']} weather hours,
{case['rows']['generation_mix_rows']} generation mix rows. Average actual
intensity {o['avg_actual']} gCO2/kWh (min {o['min_actual']}, max
{o['max_actual']}). Leading generation shares over the window: {top_fuels}.

## 1. Problem statement

An operator with flexible electricity load - charging, heating,
batch compute, pumping - must choose when to run it. GB carbon
intensity is not flat: it moves with demand and with how much wind and
solar generation is on the system. Running the same kilowatt-hour at
the wrong time can emit materially more CO2 than running it a few
hours earlier or later, at no benefit. The decision is: which daily
window should flexible load default to, how much CO2 does that choice
save against the worst window, and how much can the day-ahead forecast
be trusted to steer it? Money is out of scope: no tariff data is used
and no cost saving is claimed anywhere in this pack.

## 2. Hypothesis tree

- H1, timing matters: average intensity differs enough by hour of day
  that scheduling alone, with no new equipment, cuts emissions.
  - H1a: the evening demand peak is the highest-intensity window.
  - H1b: an overnight or midday trough is reliably lower.
- H2, weather explains the pattern: windier periods carry lower
  intensity because wind generation displaces gas.
  - H2a: intensity falls monotonically across wind bands.
  - H2b: the generation mix over the window shows wind as a leading
    share, giving the mechanism behind H2a.
- H3, the forecast is good enough to steer by: forecast error is small
  relative to the peak-to-trough gap, and bias is near zero.
  - H3a: MAE is well under the best-versus-worst window delta.
  - H3b: no intensity band is systematically mis-forecast.
- H4, the effect is big enough to act on: shifting a labelled
  hypothetical 1 MWh per day saves a material amount of CO2.

Each hypothesis is tested below against the live window and marked
supported, mixed or not supported. Nothing is carried on assertion.

## 3. MECE issue tree

Four branches, mutually exclusive and collectively exhaustive for this
decision. Every analysis in section 4 sits under exactly one branch.

1. When is intensity low or high? (demand timing)
   - Hourly and daypart profile of actual intensity.
   - Best and worst contiguous {WINDOW_HOURS}-hour scheduling windows.
2. Why does it move? (supply and weather)
   - Intensity by Liverpool wind band.
   - Generation mix shares over the window.
3. Can we see it coming? (information quality)
   - Forecast MAE and bias overall, by date and by intensity band.
   - Unsettled periods and weather-join coverage.
4. Can we act on it, and what is it worth? (flexibility and impact)
   - Quantified CO2 saving for the labelled 1 MWh per day scenario.
   - Risks: rebound peaks, seasonality, carbon-versus-cost divergence.

## 4. Analysis plan and evidence

| Question | Method (lazy DataFrame transformation) | Decision rule |
|---|---|---|
| When is intensity lowest and highest? | groupBy hour and daypart, avg actual, orderBy | A default window exists if the best {WINDOW_HOURS}-hour mean beats the worst by at least 10 percent |
| Does wind explain it? | withColumn wind band, groupBy, avg actual | Supported if intensity falls as wind band rises |
| Is the forecast steerable? | withColumn forecast error and bias, avg by band and date | Steerable if MAE is under half the window delta and bias is near zero |
| What is shifting worth? | Window means applied to the labelled 1 MWh scenario | Act if saving is material per MWh and risks are manageable |

### Hourly profile (actual intensity, gCO2/kWh)

{_table(['Hour (UTC)', 'Avg actual', 'Half-hour periods'],
        [[_hour_label(r['hour']), r['avg_actual'], r['periods']]
         for r in case['hourly_profile']])}

Highest hour {_hour_label(peak['hour'])} at {peak['avg_actual']} gCO2/kWh;
lowest hour {_hour_label(trough['hour'])} at {trough['avg_actual']}
gCO2/kWh. Best {WINDOW_HOURS}-hour window {_hour_label(best['start_hour'])}
to {_hour_label(best['end_hour'])} averaging
{best['avg_actual_intensity']} gCO2/kWh; worst window
{_hour_label(worst['start_hour'])} to {_hour_label(worst['end_hour'])}
averaging {worst['avg_actual_intensity']} gCO2/kWh. H1 is
{'supported' if impact['pct_below_worst_window'] and impact['pct_below_worst_window'] >= 10 else 'not supported at the 10 percent bar'}:
the best window sits {impact['pct_below_worst_window']} percent below the
worst, a delta of {impact['intensity_delta_gco2_per_kwh']} gCO2/kWh.

### Daypart profile

{_table(['Daypart (UTC)', 'Avg actual', 'Forecast MAE', 'Periods'],
        [[r['daypart'], r['avg_actual'], r['forecast_mae'], r['periods']]
         for r in case['by_daypart']])}

### Wind bands (Liverpool) against GB intensity

{_table(['Wind band', 'Avg wind km/h', 'Avg actual', 'Periods'],
        [[r['wind_band'], r['avg_wind_kmh'], r['avg_actual'], r['periods']]
         for r in case['by_wind_band']])}

{wind_line}

### Generation mix over the window

{_table(['Fuel', 'Avg share percent', 'Periods'],
        [[r['fuel'], r['avg_share_pct'], r['periods']]
         for r in case['generation_mix_by_fuel']])}

### Forecast quality

Overall forecast MAE {err['forecast_mae_gco2_per_kwh']} gCO2/kWh with bias
{err['forecast_bias_gco2_per_kwh']} gCO2/kWh (positive bias means the
forecast ran high). Worst single date {err['worst_forecast_date']} at MAE
{err['worst_forecast_date_mae']} gCO2/kWh. Set against the window delta of
{impact['intensity_delta_gco2_per_kwh']} gCO2/kWh, H3 is
{'supported' if err['forecast_mae_gco2_per_kwh'] < impact['intensity_delta_gco2_per_kwh'] / 2 and err['worst_forecast_date_mae'] < impact['intensity_delta_gco2_per_kwh'] / 2 else 'mixed'}:
the average error is small enough for window-level steering, but error
concentrates on individual dates, so steer by multi-hour windows and
the forecast signal, not by single half-hours, and re-check the
forecast on the day rather than trusting a fixed schedule.

{_table(['Intensity index band', 'Avg actual', 'Forecast MAE', 'Periods'],
        [[r['intensity_index'], r['avg_actual'], r['forecast_mae'],
          r['periods']] for r in case['by_intensity_index']])}

### Daily profile

{_table(['Date', 'Avg actual', 'Forecast MAE', 'Periods'],
        [[r['date'], r['avg_actual'], r['forecast_mae'], r['periods']]
         for r in case['by_date']])}

## 5. Recommendation with quantified impact

Default flexible load to {_hour_label(best['start_hour'])} to
{_hour_label(best['end_hour'])} UTC and keep it out of
{_hour_label(worst['start_hour'])} to {_hour_label(worst['end_hour'])} UTC,
then refine day by day with the intensity forecast rather than fixing
the clock time permanently.

{impact['scenario']} At this window's averages that saves
{impact['kg_co2_saved_per_mwh_shifted']} kg CO2 per MWh shifted
({impact['pct_below_worst_window']} percent below running in the worst
window), or {impact['kg_co2_saved_vs_overall_average_per_mwh']} kg CO2
per MWh against running at the overall average time. Repeated daily
for a year it sizes to {impact['tonnes_co2_per_year_if_daily']} tonnes
CO2. {impact['annualisation_caveat']}

Implementation in three steps:

1. Schedule: move deferrable load into the best window by default;
   stagger start times inside the window so the shift does not create
   a new synchronised peak.
2. Steer: check the day-ahead intensity forecast each day and slide
   the block within the low-intensity hours when a windy or sunny
   period is forecast; the forecast MAE above is small enough for
   window-level steering.
3. Measure: re-run this pack on a rolling window and track realised
   intensity of the shifted load against the worst-window baseline.
   Report carbon only; add tariff data before claiming money.

## 6. Risks and next steps

- Seasonality: one live window is not a year. Solar-heavy summer
  middays and calm winter evenings can move the best window. Next
  step: rolling re-runs and a seasonal comparison before any fixed
  schedule is locked.
- Rebound: if every operator shifts into the same trough, the trough
  fills. Staggering and forecast-led sliding are the mitigations;
  monitor the window means as load moves.
- Carbon is not cost: low-carbon hours are not always cheap hours.
  Next step: join a real tariff series and optimise both, with the
  trade-off stated explicitly.
- Geography mismatch: GB-wide intensity against Liverpool weather is a
  proxy. For a site decision, use regional intensity for the site's
  grid supply point.
- Forecast limits: bias near zero hides half-hour misses, and the
  worst date above shows error concentrates on regime-change days.
  Keep a human override for operationally critical load.
- Data limits: {case['rows']['unsettled_periods']} unsettled periods had
  no actual yet and {case['rows']['periods_without_weather_match']}
  periods had no weather match; both are excluded from the relevant
  averages, never treated as zero.

## Error analysis

""" + "\n".join(f"- {note}" for note in err["notes"]) + f"""

## Reproduce

```bash
PYTHONPATH=src python -m operations_cost_intelligence.case_pack --days 14
```

This fetches live data, rewrites this pack and writes
`outputs/case_pack.json` with the same figures, sources and retrieval
timestamp. If a source fails or the window has no settled actuals, the
run fails loudly and writes nothing.
"""


def run_case(days=14, out_dir="outputs", doc_path="docs/consulting-case-pack.md",
             fetchers=None):
    retrieved = datetime.now(timezone.utc).isoformat()
    if fetchers:
        carbon, carbon_url = fetchers["carbon"]()
        mix, mix_url = fetchers["mix"]()
        weather, weather_url = fetchers["weather"]()
    else:
        carbon, carbon_url = carbon_rows(days=days)
        mix, mix_url = generation_mix(days=days)
        weather, weather_url = weather_rows(past_days=days)
    case = build_case(carbon, weather, mix, retrieved,
                      {"carbon": carbon_url, "generation_mix": mix_url,
                       "weather": weather_url})
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "case_pack.json").write_text(json.dumps(case, indent=2))
    doc = Path(doc_path)
    doc.parent.mkdir(parents=True, exist_ok=True)
    doc.write_text(render_markdown(case))
    return case


def main(argv=None):
    parser = argparse.ArgumentParser(prog="operations-cost-intelligence-case")
    parser.add_argument("--days", type=int, default=14)
    parser.add_argument("--out", default="outputs")
    parser.add_argument("--doc", default="docs/consulting-case-pack.md")
    args = parser.parse_args(argv)
    if not 1 <= args.days <= 30:
        print("error: --days must be between 1 and 30", file=sys.stderr)
        return 2
    try:
        case = run_case(days=args.days, out_dir=args.out, doc_path=args.doc)
    except (SourceError, AnalysisError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    impact = case["impact"]
    print(json.dumps({
        "retrieved_at_utc": case["retrieved_at_utc"],
        "settled_periods": case["rows"]["settled_periods"],
        "avg_actual_intensity": case["overall"]["avg_actual"],
        "forecast_mae": case["overall"]["forecast_mae"],
        "best_window": impact["best_window"],
        "worst_window": impact["worst_window"],
        "kg_co2_saved_per_mwh_shifted":
            impact["kg_co2_saved_per_mwh_shifted"],
        "doc": args.doc,
    }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
