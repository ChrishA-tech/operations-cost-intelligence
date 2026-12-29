# Operations Cost Intelligence

Live operations cost intelligence for GB electricity carbon intensity, joined with Liverpool weather in DuckDB SQL, with data quality gates, forecasting backtests, anomaly detection, a propensity-style high-intensity model, Power BI-ready CSV exports, a Power BI semantic model (star schema, DAX measures, TMDL and PBIP project files), a plain HTML dashboard, a PySpark-style lazy DataFrame API in pure Python, and a consulting-style case pack built on it.

[![CI](https://github.com/ChrishA-tech/operations-cost-intelligence/actions/workflows/ci.yml/badge.svg)](https://github.com/ChrishA-tech/operations-cost-intelligence/actions/workflows/ci.yml)

## Live sources

| Source | Endpoint | Grain |
|---|---|---|
| Carbon Intensity API (National Energy System Operator) | `https://api.carbonintensity.org.uk/intensity/{from}/{to}` | Half-hourly forecast and actual intensity, gCO2/kWh |
| Carbon Intensity API | `https://api.carbonintensity.org.uk/generation/{from}/{to}` | Half-hourly generation mix by fuel, percent |
| Open-Meteo | `https://api.open-meteo.com/v1/forecast` | Hourly temperature, wind and precipitation for Liverpool |

Data is fetched live at run time. Source URLs and retrieval timestamp are written to `outputs/summary.json` on every run. There is no fallback data: if a source fails or its schema drifts, the run fails loudly with a named error.

## Verified live run, 18 December 2026 02:18 UTC

Run twice with identical headline metrics.

| Metric | Value |
|---|---|
| Carbon periods (14 days, half-hourly) | 673 |
| Weather hours | 360 |
| Generation mix fuels | 9 |
| Quality gates | 5 of 5 passed |
| Seasonal naive forecast backtest (48-period season) | MAE 37.51, RMSE 50.84, n=537 |
| Moving average forecast backtest (48 periods) | MAE 29.00, RMSE 37.86, n=581 |
| Anomalies at z-score 3.0 or above | 0 |
| Propensity-style high-intensity model | In-sample AUC 0.822, top-quartile threshold 225.5 gCO2/kWh |
| Tests | 58 passed, 88 percent coverage (including Power BI and venue integration tests) |

## What it does

- Ingests live carbon intensity, generation mix and weather into DuckDB tables.
- SQL analytics layer: hourly join of carbon and weather, daily rollup with forecast MAE, unitless cost index.
- Data quality gates before modelling: rows present, unique periods, actual coverage at least 90 percent, intensity within 0 to 600, forecast present.
- Forecasting backtests: seasonal naive and moving average, expanding evaluation over the live window.
- Anomaly detection: z-score flags on actual intensity.
- Propensity-style model: logistic regression by gradient descent estimating the probability that an hour is in the top quartile of intensity, from temperature, wind, precipitation and hour of day.
- Exports: `daily_rollup.csv`, `hourly_cost.csv`, `generation_mix.csv` and `summary.json`. The CSV files are Power BI-ready: flat, typed, one header row. `dashboard.html` is a plain HTML summary, not Power BI, and no Power BI use is claimed.

## Error handling end to end

| Layer | Handling |
|---|---|
| Live sources | Timeout, retries with backoff, named `SourceError` on failure or schema drift, no fallback data |
| Quality gates | Named `QualityGateError` listing failed gates, modelling never runs on failed data |
| CLI | Invalid `--days` exits code 2, source and gate failures exit code 1 with a plain message |
| Models | Empty or mismatched inputs raise, AUC returns NaN when a class is absent rather than a fake score |

## Error analysis

- The moving average beats seasonal naive by 8.51 MAE points on this window. Half-hourly intensity 24 hours ago is a weak predictor when weather regimes shift within a day, while a 48-period mean tracks the current regime. Both are reported; the weaker baseline is not hidden.
- Zero anomalies at z-score 3.0 is a real finding, not a bug: intensity over this window is broadly distributed rather than spiky, so a fixed z threshold flags nothing. A rolling-window residual method would be the next step before operational alerting.
- The propensity AUC of 0.822 is in-sample on the same 14-day window used to fit it. It shows weather and hour carry signal, mainly wind, but it is not an out-of-sample performance claim and not causal.
- The cost index is unitless (actual intensity divided by 100). It is not a tariff, not pounds, and must not be read as money saved or spent.
- Carbon intensity is GB-wide while weather is Liverpool point data. The join is an operational proxy, not a local grid measurement.

## Power BI semantic model

The `powerbi/` folder is a Power BI project built from the live pipeline
outputs by `python -m operations_cost_intelligence.powerbi`:

- Star schema in `powerbi/data/`: DimDate (contiguous, for time
  intelligence), DimTime, DimFuel, FactHourly and FactGenerationMix,
  with validated keys, foreign keys and mix percentages summing to 100
  per period.
- `OperationsCostIntelligence.pbip` with SemanticModel in TMDL format:
  typed Power Query partitions, 5 single-direction relationships and a
  DataFolder parameter pointing at the star schema CSV files.
- 14 DAX measures in a _Measures table (intensity, forecast MAE and
  bias, cost index, high-intensity share, weather, renewable, wind and
  gas share), copied readably to `powerbi/measures.dax`.
- `powerbi/manifest.json` records row counts, provenance, visuals and
  mirror metrics computed in Python, so the DAX logic is verified by
  tests without Power BI Desktop.
- Overview report page (1280 by 720) with 8 visuals in PBIR format,
  one `visual.json` per visual: 4 KPI cards (Avg Actual Intensity,
  Forecast MAE, Renewable Share %, High Intensity Share), a line chart
  of actual versus forecast intensity by date, a bar chart of average
  mix percent by fuel, a column chart of average actual intensity by
  hour, and a daily summary table. The generator writes the visuals,
  so rebuilding the project keeps them. `validate_report` checks the
  PBIR version file, page bounds, visual overlap, query roles and that
  every measure and column reference exists in the model.

![Power BI Overview preview](docs/powerbi-overview-preview.svg)

Preview render from the `powerbi/data` CSV files in the Overview
layout, checked 22 December 2026. It is not a Power BI Desktop
screenshot: no Desktop is available in this environment.

Verified build, 19 December 2026: DimDate 15 rows, DimTime 24, DimFuel 9,
FactHourly 337 hours (315 with actual intensity), FactGenerationMix
6,057 rows over 673 half-hour periods. Mirror metrics: average actual
intensity 167.5 gCO2/kWh, forecast MAE 11.30, bias 3.57, renewable
share 45.0 percent, wind 35.1 percent, gas 36.4 percent. Hourly facts
come from the verified live run retrieved 18 December 2026 02:18 UTC;
the generation mix for the same window was retrieved live on
19 December 2026 19:35 UTC from the ranged endpoint.

Honest limits: the model and visuals are structure-validated by tests
and mirror metrics. The project has not been opened in Power BI
Desktop in this environment, so set the DataFolder parameter to the
local `powerbi/data` path, refresh in Desktop and check each visual
renders before claiming a working report. The first and last dates
are partial days from the retrieval window, so daily averages for
those dates rest on fewer hours.

Error analysis for this layer:

- The latest-only generation endpoint returned an empty object on
  19 December 2026 while the ranged endpoint returned full data. The
  pipeline now uses the ranged endpoint and still fails loudly on
  empty or drifting payloads, with no fallback data.
- 22 hourly rows have no actual intensity (unsettled periods). They are
  kept as blanks so DAX averages ignore them instead of treating them
  as zero, and the manifest counts hours with actual separately.
- Renewable share must divide summed renewable percent by mix periods.
  Averaging renewable rows directly understates it, because each period
  has several renewable fuels. The mirror metric caught this.

## Consulting-style case pack and PySpark-style transformations

[docs/consulting-case-pack.md](docs/consulting-case-pack.md) is an
independent, consulting-style case on public live data: problem
statement, hypothesis tree, MECE issue tree, analysis plan with
decision rules, a recommendation with quantified impact, and risks
and next steps. There is no client, no consultancy affiliation and no
engagement behind it, and no money saving is claimed because no
tariff data is used.

The analysis runs on `spark_style.py`, a small lazy DataFrame-style
API in pure Python: `select`, `filter`, `withColumn`, `groupBy`,
`agg` (avg, sum, count, min, max), `orderBy`, `when` expressions and
actions (`collect`, `count`, `show`, `explain`). It is PySpark-style
only. It is not Apache Spark and not PySpark: no JVM, no cluster, no
distributed execution, no Spark dependency. Transformations build a
plan and run nothing until an action; a callable source is not called
before then. Null semantics follow Spark SQL: arithmetic and
comparisons with null produce null, filter keeps only true rows,
aggregates ignore nulls, ascending order puts nulls first and
descending puts them last, and division by zero returns null.
Differences are stated, not hidden: column validation happens at
action time, groupBy output is deterministic first-seen order, and
there is no join, so the carbon-to-weather join is plain Python
before the lazy transformations take over. Unknown columns, duplicate
output names and aggregates in select raise a named `AnalysisError`.

Verified live run, 20 December 2026 03:37 UTC, 14-day window,
retrieved from the Carbon Intensity API and Open-Meteo with source
URLs and timestamp in `outputs/case_pack.json`:

| Metric | Value |
|---|---|
| Carbon periods / settled with actual | 655 / 611 |
| Average actual intensity | 147.25 gCO2/kWh (min 36, max 261) |
| Best 4-hour window (UTC) | 00:00-04:00, 116.14 gCO2/kWh |
| Worst 4-hour window (UTC) | 15:00-19:00, 173.42 gCO2/kWh |
| Labelled scenario saving | 57.28 kg CO2 per MWh shifted, 33.0 percent below the worst window |
| Forecast MAE / bias | 16.48 / 6.36 gCO2/kWh, worst date 19 December at MAE 52.0 |
| Wind bands (Liverpool) | 179.58 gCO2/kWh under 10 km/h falling to 107.0 at 30 km/h and above (6 periods) |
| Generation mix leaders | Wind 40.0 percent, gas 32.3 percent, nuclear 11.4 percent |
| Tests | 49 passed (31 new for the lazy API and case pack) |

Error analysis for this layer:

- The first live run matched zero weather rows: carbon periods arrive
  as `2026-12-20T03:30Z` while weather hours carry seconds,
  `2026-12-20T03:00:00Z`, so whole-string comparison put every period
  in the unknown wind band. The join key is now truncated to hour
  grain on both sides, a zero-match join raises `AnalysisError`
  instead of analysing silently, and regression tests pin both.
- Forecast quality is marked mixed, not supported: average MAE is
  small against the 57.28 gCO2/kWh window delta, but error
  concentrates on single dates (52.0 MAE on 19 December), so the
  recommendation steers by multi-hour windows and re-checks daily.
- The 1 MWh per day scenario is a labelled hypothetical for sizing,
  not a client load. The yearly figure repeats one window 365 times
  and is an illustration, not a forecast. Shifting load at scale
  would move the window averages themselves.
- Settled actuals arrive unevenly (44 unsettled periods, daily rows
  below a full 48), and the windiest band rests on 6 periods. Counts
  travel with every average in the pack so thin evidence is visible.

## AWS deployment

Plan only, nothing deployed: see
[docs/aws-deployment-plan.md](docs/aws-deployment-plan.md). Lambda,
EventBridge, S3 and Athena design with cost shape, approval checklist
and teardown. No AWS account has been used and no spend incurred.

## Venue ticketing, EPOS and CRM integration layer

`venue_integration.py` demonstrates the integration pattern between
venue business systems: ticketing orders, EPOS (electronic point of
sale) till transactions and CRM (customer relationship management)
records are schema-validated, deduplicated and reconciled by customer,
with duplicates, invalid records and customers missing from CRM sent
to an exception queue for a human owner instead of being silently
counted or dropped. Outputs are BI-ready: `venue_summary.json`,
`venue_exceptions.csv`, `venue_bi_by_event.csv` and a plain
`venue_dashboard.html`.

Verified demo run, 29 December 2026, seed 7: 58 paid ticketing orders,
151 tickets, ticketing revenue GBP 5,995.00, 81 EPOS transactions,
EPOS revenue GBP 2,653.79, 25 matched customers of 40 CRM records and
3 exceptions queued (one duplicate order, one ticketing customer and
one EPOS customer missing from CRM, all planted). Refunded orders are
excluded from revenue and tickets sold. Schema drift fails loudly
with a named `VenueDataError`.

Honest limits: the demo records are synthetic, deterministic and
labelled synthetic in every output. This is not Momentus, Kappture or
any real venue system, it holds no real customer data, and it is not
a live venue deployment. Real use would replace the demo generator
with authenticated API or file extracts from the system owners, with
data protection review before any personal data is processed.

Run it:

```bash
PYTHONPATH=src python -m operations_cost_intelligence.venue_integration --out outputs-venue
```

## Run it

```bash
pip install -r requirements.txt
PYTHONPATH=src python -m operations_cost_intelligence.cli --days 14 --out outputs
PYTHONPATH=src python -m operations_cost_intelligence.powerbi --outputs outputs --out powerbi
PYTHONPATH=src python -m operations_cost_intelligence.case_pack --days 14
```

Tests:

```bash
python -m unittest discover -s tests -v
```

## Licence

MIT. See [LICENSE](LICENSE).
