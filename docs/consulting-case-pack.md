# Consulting-style case pack: when should flexible load run?

Independent consulting-style case on public live data. No client, no consultancy affiliation, no engagement. Transformations use the PySpark-style lazy DataFrame API in pure Python (spark_style.py). Not Apache Spark, not PySpark.

Live data retrieved 2026-12-20T03:37:49.855296+00:00 UTC.

| Source | Endpoint |
|---|---|
| Carbon Intensity API (National Energy System Operator) | `https://api.carbonintensity.org.uk/intensity/2026-12-06T03:00Z/2026-12-20T03:00Z` |
| Carbon Intensity API, generation mix | `https://api.carbonintensity.org.uk/generation/2026-12-06T03:00Z/2026-12-20T03:00Z` |
| Open-Meteo, Liverpool weather | `https://api.open-meteo.com/v1/forecast?latitude=53.41&longitude=-2.98&hourly=temperature_2m,wind_speed_10m,precipitation&past_days=14&forecast_days=1&timezone=UTC` |

Window: 655 half-hourly carbon periods,
611 settled with actual intensity,
360 weather hours,
5895 generation mix rows. Average actual
intensity 147.25 gCO2/kWh (min 36, max
261). Leading generation shares over the window: wind 40.0 percent, gas 32.3 percent, nuclear 11.4 percent.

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
   - Best and worst contiguous 4-hour scheduling windows.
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
| When is intensity lowest and highest? | groupBy hour and daypart, avg actual, orderBy | A default window exists if the best 4-hour mean beats the worst by at least 10 percent |
| Does wind explain it? | withColumn wind band, groupBy, avg actual | Supported if intensity falls as wind band rises |
| Is the forecast steerable? | withColumn forecast error and bias, avg by band and date | Steerable if MAE is under half the window delta and bias is near zero |
| What is shifting worth? | Window means applied to the labelled 1 MWh scenario | Act if saving is material per MWh and risks are manageable |

### Hourly profile (actual intensity, gCO2/kWh)

| Hour (UTC) | Avg actual | Half-hour periods |
|---|---|---|
| 00:00 | 114.08 | 24 |
| 01:00 | 111.42 | 24 |
| 02:00 | 117.04 | 25 |
| 03:00 | 122.04 | 26 |
| 04:00 | 125.65 | 26 |
| 05:00 | 141.19 | 26 |
| 06:00 | 154.39 | 28 |
| 07:00 | 162.75 | 28 |
| 08:00 | 158.77 | 26 |
| 09:00 | 156.27 | 26 |
| 10:00 | 151.27 | 26 |
| 11:00 | 148.69 | 26 |
| 12:00 | 151.04 | 26 |
| 13:00 | 157.5 | 26 |
| 14:00 | 164.19 | 26 |
| 15:00 | 172.0 | 26 |
| 16:00 | 176.31 | 26 |
| 17:00 | 175.81 | 26 |
| 18:00 | 169.58 | 24 |
| 19:00 | 162.96 | 24 |
| 20:00 | 153.71 | 24 |
| 21:00 | 139.54 | 24 |
| 22:00 | 123.33 | 24 |
| 23:00 | 114.71 | 24 |

Highest hour 16:00 at 176.31 gCO2/kWh;
lowest hour 01:00 at 111.42
gCO2/kWh. Best 4-hour window 00:00
to 04:00 averaging
116.14 gCO2/kWh; worst window
15:00 to 19:00
averaging 173.42 gCO2/kWh. H1 is
supported:
the best window sits 33.0 percent below the
worst, a delta of 57.28 gCO2/kWh.

### Daypart profile

| Daypart (UTC) | Avg actual | Forecast MAE | Periods |
|---|---|---|---|
| 16-20 evening peak | 167.94 | 14.59 | 124 |
| 11-15 midday | 158.68 | 10.07 | 130 |
| 06-10 morning | 156.75 | 17.97 | 134 |
| 21-23 late evening | 125.86 | 25.1 | 72 |
| 00-05 overnight | 122.18 | 18.13 | 151 |

### Wind bands (Liverpool) against GB intensity

| Wind band | Avg wind km/h | Avg actual | Periods |
|---|---|---|---|
| under 10 km/h | 6.7 | 179.58 | 185 |
| 10-19 km/h | 14.2 | 148.04 | 272 |
| 20-29 km/h | 24.2 | 107.01 | 148 |
| 30 km/h and above | 31.0 | 107.0 | 6 |

Calm periods (under 10 km/h in Liverpool) averaged 179.58 gCO2/kWh against 107.0 gCO2/kWh in the windiest band (30 km/h and above), consistent with wind generation displacing gas, though the GB-wide intensity and Liverpool point weather make this an association, not proof.

### Generation mix over the window

| Fuel | Avg share percent | Periods |
|---|---|---|
| wind | 40.0 | 655 |
| gas | 32.3 | 655 |
| nuclear | 11.4 | 655 |
| biomass | 7.5 | 655 |
| imports | 5.3 | 655 |
| other | 1.4 | 655 |
| hydro | 1.2 | 655 |
| solar | 0.9 | 655 |
| coal | 0.0 | 655 |

### Forecast quality

Overall forecast MAE 16.48 gCO2/kWh with bias
6.36 gCO2/kWh (positive bias means the
forecast ran high). Worst single date 2026-12-19 at MAE
52.0 gCO2/kWh. Set against the window delta of
57.28 gCO2/kWh, H3 is
mixed:
the average error is small enough for window-level steering, but error
concentrates on individual dates, so steer by multi-hour windows and
the forecast signal, not by single half-hours, and re-check the
forecast on the day rather than trusting a fixed schedule.

| Intensity index band | Avg actual | Forecast MAE | Periods |
|---|---|---|---|
| low | 68.77 | 30.9 | 133 |
| moderate | 127.01 | 16.66 | 256 |
| high | 201.29 | 9.69 | 137 |
| very high | 243.91 | 4.34 | 85 |

### Daily profile

| Date | Avg actual | Forecast MAE | Periods |
|---|---|---|---|
| 2026-12-06 | 247.91 | 4.07 | 43 |
| 2026-12-07 | 232.21 | 4.54 | 48 |
| 2026-12-08 | 207.46 | 6.02 | 48 |
| 2026-12-09 | 155.04 | 10.85 | 48 |
| 2026-12-10 | 95.46 | 9.31 | 48 |
| 2026-12-11 | 172.12 | 12.31 | 48 |
| 2026-12-12 | 209.56 | 7.88 | 16 |
| 2026-12-13 | 107.78 | 18.53 | 36 |
| 2026-12-14 | 119.4 | 12.56 | 48 |
| 2026-12-15 | 116.12 | 16.5 | 48 |
| 2026-12-16 | 126.31 | 15.9 | 48 |
| 2026-12-17 | 114.48 | 27.54 | 48 |
| 2026-12-18 | 90.56 | 35.1 | 48 |
| 2026-12-19 | 96.56 | 52.0 | 36 |

## 5. Recommendation with quantified impact

Default flexible load to 00:00 to
04:00 UTC and keep it out of
15:00 to 19:00 UTC,
then refine day by day with the intensity forecast rather than fixing
the clock time permanently.

Hypothetical, labelled: move 1,000 kWh (1 MWh) of flexible load per day from the worst 4-hour window to the best, at this window's average intensities. Not a client figure. At this window's averages that saves
57.28 kg CO2 per MWh shifted
(33.0 percent below running in the worst
window), or 31.11 kg CO2
per MWh against running at the overall average time. Repeated daily
for a year it sizes to 20.91 tonnes
CO2. The yearly figure repeats one live window 365 times. It is a sizing illustration, not a forecast: intensity varies by season, and shifting load at scale would itself move the window averages.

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
- Data limits: 44 unsettled periods had
  no actual yet and 0
  periods had no weather match; both are excluded from the relevant
  averages, never treated as zero.

## Error analysis

- Forecast bias smaller than the MAE means errors partly cancel on average but individual half-hours still miss; scheduling should use windows, not single periods.
- Check period counts before trusting a band average: the windiest band can rest on very few periods in a calm window, and settled actuals arrive unevenly, so daily rows do not all carry a full 48 periods.
- Unsettled periods have forecast but no actual yet. They are excluded from every actual average, never read as zero.
- Carbon intensity is GB-wide while weather is Liverpool point data. Wind bands explain part of the pattern; they do not prove Liverpool wind caused GB intensity.
- One live window cannot speak for other seasons. The recommendation is to re-run this pack on a rolling window before locking a schedule.
- No price or tariff data is used, so no money saving is claimed. Carbon and cost can move in opposite directions.

## Reproduce

```bash
PYTHONPATH=src python -m operations_cost_intelligence.case_pack --days 14
```

This fetches live data, rewrites this pack and writes
`outputs/case_pack.json` with the same figures, sources and retrieval
timestamp. If a source fails or the window has no settled actuals, the
run fails loudly and writes nothing.
