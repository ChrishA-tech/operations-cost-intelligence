# Operations Cost Intelligence

Live operations cost intelligence for GB electricity carbon intensity, joined with Liverpool weather in DuckDB SQL, with data quality gates, forecasting backtests, anomaly detection, a propensity-style high-intensity model, Power BI-ready CSV exports, a Power BI semantic model (star schema, DAX measures, TMDL and PBIP project files) and a plain HTML dashboard.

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
| Tests | 18 passed, 88 percent coverage (including Power BI model tests) |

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
- `powerbi/manifest.json` records row counts, provenance and mirror
  metrics computed in Python, so the DAX logic is verified by tests
  without Power BI Desktop.

Verified build, 19 December 2026: DimDate 15 rows, DimTime 24, DimFuel 9,
FactHourly 337 hours (315 with actual intensity), FactGenerationMix
6,057 rows over 673 half-hour periods. Mirror metrics: average actual
intensity 167.5 gCO2/kWh, forecast MAE 11.30, bias 3.57, renewable
share 45.0 percent, wind 35.1 percent, gas 36.4 percent. Hourly facts
come from the verified live run retrieved 18 December 2026 02:18 UTC;
the generation mix for the same window was retrieved live on
19 December 2026 19:35 UTC from the ranged endpoint.

Honest limits: the model is structure-validated by tests and mirror
metrics. It has not been opened in Power BI Desktop in this
environment, so set the DataFolder parameter to the local
`powerbi/data` path and refresh in Desktop before claiming a working
report. The report page is a blank Overview page ready for visuals.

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

## AWS deployment

Plan only, nothing deployed: see
[docs/aws-deployment-plan.md](docs/aws-deployment-plan.md). Lambda,
EventBridge, S3 and Athena design with cost shape, approval checklist
and teardown. No AWS account has been used and no spend incurred.

## Run it

```bash
pip install -r requirements.txt
PYTHONPATH=src python -m operations_cost_intelligence.cli --days 14 --out outputs
PYTHONPATH=src python -m operations_cost_intelligence.powerbi --outputs outputs --out powerbi
```

Tests:

```bash
python -m unittest discover -s tests -v
```

## Skills used

| Skill | Used for |
|---|---|
| Career Ops truthfulness | Live metrics only, in-sample and unitless limits stated plainly |
| ECC selected | Verification loop, error handling, quality gates |
| Karpathy rules | Assumptions first, simplest complete build, loop until checks pass |
| Ponytail | One dependency (DuckDB), stdlib models, no dashboard framework |
| Elephant Goldfish | Challenge pass on baselines, anomaly threshold and AUC honesty |
| Unslop and documents | README tables, normal hyphen, clean formatting |

## Licence

MIT. See [LICENSE](LICENSE).
