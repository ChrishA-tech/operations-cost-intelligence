import csv, json
from datetime import datetime, timezone
from pathlib import Path
import duckdb
from .errors import QualityGateError
from .models import seasonal_naive_backtest, moving_average_backtest, anomaly_flags, logistic_propensity
from .sources import carbon_rows, generation_mix, weather_rows

def quality_gates(rows):
    gates={}
    gates["rows_positive"]=len(rows)>0
    starts=[r["period_start"] for r in rows]
    gates["periods_unique"]=len(starts)==len(set(starts))
    actual=[r["actual_intensity"] for r in rows if r["actual_intensity"] is not None]
    gates["actual_coverage_90pct"]=len(actual)>=0.9*len(rows) if rows else False
    gates["intensity_range_0_600"]=all(0<=v<=600 for v in actual)
    gates["forecast_present"]=all(r["forecast_intensity"] is not None for r in rows)
    failed=[k for k,v in gates.items() if not v]
    if failed: raise QualityGateError(f"quality gates failed: {failed}")
    return gates

def run(out_dir="outputs", days=14, fetchers=None):
    retrieved=datetime.now(timezone.utc).isoformat()
    if fetchers:
        carbon,carbon_url=fetchers["carbon"](); mix,mix_url=fetchers["mix"](); weather,weather_url=fetchers["weather"]()
    else:
        carbon,carbon_url=carbon_rows(days=days); mix,mix_url=generation_mix(days=days); weather,weather_url=weather_rows(past_days=days)
    gates=quality_gates(carbon)
    out=Path(out_dir); out.mkdir(parents=True,exist_ok=True)
    con=duckdb.connect(str(out/"operations.duckdb"))
    con.execute("CREATE OR REPLACE TABLE carbon(period_start TIMESTAMP, period_end TIMESTAMP, forecast_intensity DOUBLE, actual_intensity DOUBLE, intensity_index VARCHAR)")
    con.executemany("INSERT INTO carbon VALUES (?,?,?,?,?)",
        [(r["period_start"],r["period_end"],r["forecast_intensity"],r["actual_intensity"],r["intensity_index"]) for r in carbon])
    con.execute("CREATE OR REPLACE TABLE weather(hour_start TIMESTAMP, temperature_c DOUBLE, wind_kmh DOUBLE, precipitation_mm DOUBLE)")
    con.executemany("INSERT INTO weather VALUES (?,?,?,?)",
        [(r["hour_start"],r["temperature_c"],r["wind_kmh"],r["precipitation_mm"]) for r in weather])
    con.execute("CREATE OR REPLACE TABLE generation_mix(period_start TIMESTAMP, fuel VARCHAR, perc DOUBLE)")
    con.executemany("INSERT INTO generation_mix VALUES (?,?,?)",[(r["period_start"],r["fuel"],r["perc"]) for r in mix])
    # SQL analytics layer: hourly join, daily rollup, cost index (unitless, not pounds)
    con.execute("""CREATE OR REPLACE VIEW hourly_cost AS
      SELECT date_trunc('hour', c.period_start) AS hour_start,
             avg(c.actual_intensity) AS actual_intensity,
             avg(c.forecast_intensity) AS forecast_intensity,
             avg(c.actual_intensity)/100.0 AS cost_index,
             w.temperature_c, w.wind_kmh, w.precipitation_mm
      FROM carbon c LEFT JOIN weather w ON date_trunc('hour', c.period_start)=w.hour_start
      GROUP BY 1,5,6,7""")
    daily=con.execute("""SELECT cast(period_start AS DATE) d, count(*) periods,
        round(avg(actual_intensity),2) avg_intensity, round(min(actual_intensity),1) min_intensity,
        round(max(actual_intensity),1) max_intensity,
        round(avg(abs(forecast_intensity-actual_intensity)),2) forecast_mae
        FROM carbon WHERE actual_intensity IS NOT NULL GROUP BY 1 ORDER BY 1""").fetchall()
    hourly=con.execute("SELECT * FROM hourly_cost ORDER BY hour_start").fetchall()
    values=[r["actual_intensity"] for r in carbon]
    seasonal=seasonal_naive_backtest(values); moving=moving_average_backtest(values)
    anomalies=anomaly_flags(values)
    for a in anomalies: a["period_start"]=carbon[a["index"]]["period_start"]
    # Propensity-style model: P(high intensity hour) from weather + hour of day
    feats=[]; labels=[]
    clean=[h for h in hourly if None not in (h[1],h[4],h[5],h[6])]
    if clean:
        threshold=sorted(h[1] for h in clean)[int(0.75*len(clean))]
        for h in clean:
            feats.append([h[4],h[5],h[6],h[0].hour]); labels.append(1 if h[1]>=threshold else 0)
        prop=logistic_propensity(feats,labels)
    else:
        threshold=None; prop={"auc":float("nan"),"weights":[],"scores":[]}
    summary={"retrieved_at_utc":retrieved,
      "sources":{"carbon":carbon_url,"generation_mix":mix_url,"weather":weather_url},
      "rows":{"carbon_periods":len(carbon),"weather_hours":len(weather),"generation_mix_rows":len(mix),"generation_mix_fuels":len({r['fuel'] for r in mix})},
      "quality_gates":gates,
      "forecast_backtest":{"seasonal_naive_48":seasonal,"moving_average_48":moving},
      "anomalies":{"count":len(anomalies),"threshold_z":3.0,"items":anomalies[:20]},
      "propensity_high_intensity":{"threshold_top_quartile":threshold,"auc_in_sample":prop["auc"],
        "note":"In-sample AUC on live window; propensity-style score, not a causal claim."},
      "cost_index_note":"Unitless index = actual intensity / 100. Not a tariff and not pounds."}
    (out/"summary.json").write_text(json.dumps(summary,indent=2,default=str))
    with open(out/"daily_rollup.csv","w",newline="") as f:
        w=csv.writer(f); w.writerow(["date","periods","avg_intensity","min_intensity","max_intensity","forecast_mae"]); w.writerows(daily)
    with open(out/"hourly_cost.csv","w",newline="") as f:
        w=csv.writer(f); w.writerow(["hour_start","actual_intensity","forecast_intensity","cost_index","temperature_c","wind_kmh","precipitation_mm"]); w.writerows(hourly)
    with open(out/"generation_mix.csv","w",newline="") as f:
        w=csv.writer(f); w.writerow(["period_start","fuel","perc"]); w.writerows([(r["period_start"],r["fuel"],r["perc"]) for r in mix])
    (out/"dashboard.html").write_text(dashboard_html(summary,daily,mix))
    con.close()
    return summary

def dashboard_html(summary,daily,mix):
    rows="".join(f"<tr><td>{d[0]}</td><td>{d[2]}</td><td>{d[3]}</td><td>{d[4]}</td><td>{d[5]}</td></tr>" for d in daily)
    latest=max((m["period_start"] for m in mix),default=None)
    mixrows="".join(f"<tr><td>{m['fuel']}</td><td>{m['perc']}</td></tr>" for m in mix if m["period_start"]==latest)
    s=summary["forecast_backtest"]["seasonal_naive_48"]
    return f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<title>Operations Cost Intelligence</title>
<style>body{{font-family:system-ui,sans-serif;margin:2rem;color:#14202b}}table{{border-collapse:collapse;margin:1rem 0}}td,th{{border:1px solid #cbd5e1;padding:.4rem .7rem;text-align:right}}th{{background:#0f3b57;color:#fff}}.card{{display:inline-block;border:1px solid #cbd5e1;border-radius:10px;padding:1rem;margin:.3rem}}</style></head>
<body><h1>Operations Cost Intelligence</h1>
<p>Live GB carbon intensity and Liverpool weather. Retrieved {summary['retrieved_at_utc']} UTC. Cost index is unitless, not a tariff.</p>
<div class="card">Carbon periods<br><strong>{summary['rows']['carbon_periods']}</strong></div>
<div class="card">Seasonal naive MAE<br><strong>{s['mae']:.2f}</strong></div>
<div class="card">Anomalies (z&gt;=3)<br><strong>{summary['anomalies']['count']}</strong></div>
<div class="card">Propensity AUC (in-sample)<br><strong>{summary['propensity_high_intensity']['auc_in_sample']:.3f}</strong></div>
<h2>Daily rollup</h2><table><tr><th>Date</th><th>Avg intensity</th><th>Min</th><th>Max</th><th>Forecast MAE</th></tr>{rows}</table>
<h2>Latest generation mix (%)</h2><table><tr><th>Fuel</th><th>Percent</th></tr>{mixrows}</table>
<p>CSV exports in this folder are Power BI-ready (flat, typed, one header row). This dashboard is plain HTML, not Power BI.</p>
</body></html>"""
