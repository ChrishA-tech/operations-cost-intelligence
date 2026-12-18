import sys, unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).parents[1]/"src"))
from operations_cost_intelligence.models import seasonal_naive_backtest, anomaly_flags, logistic_propensity, auc
from operations_cost_intelligence.pipeline import quality_gates, run
from operations_cost_intelligence.errors import SourceError, QualityGateError
from operations_cost_intelligence.sources import carbon_rows, weather_rows
import tempfile

class Models(unittest.TestCase):
    def test_seasonal(self):
        r=seasonal_naive_backtest([100.0]*96); self.assertEqual(r["mae"],0.0); self.assertEqual(r["n"],48)
    def test_anomaly(self):
        vals=[100.0]*50+[300.0]; flags=anomaly_flags(vals,threshold=3.0)
        self.assertTrue(any(f["value"]==300.0 for f in flags))
    def test_propensity(self):
        feats=[[float(i),float(i%5)] for i in range(40)]; labels=[1 if i>=20 else 0 for i in range(40)]
        r=logistic_propensity(feats,labels); self.assertGreater(r["auc"],0.9)
    def test_auc_ties(self): self.assertEqual(auc([0.5,0.5],[1,0]),0.5)
class Gates(unittest.TestCase):
    def row(self,i): return {"period_start":f"t{i}","forecast_intensity":100,"actual_intensity":90}
    def test_pass(self): self.assertTrue(all(quality_gates([self.row(i) for i in range(10)]).values()))
    def test_duplicate_fails(self):
        with self.assertRaises(QualityGateError): quality_gates([self.row(1),self.row(1)])
    def test_range_fails(self):
        r=self.row(1); r["actual_intensity"]=999
        with self.assertRaises(QualityGateError): quality_gates([r])
class Sources(unittest.TestCase):
    def test_schema_drift(self):
        with self.assertRaises(SourceError): carbon_rows(fetch=lambda url:{"data":[]})
        with self.assertRaises(SourceError): weather_rows(fetch=lambda url:{"hourly":{}})
    def test_pipeline_fixture(self):
        # Tiny labelled test fixture only, never presented as project data.
        carbon=[{"period_start":f"2026-12-{(i//48)+1:02d}T{(i%48)//2:02d}:{(i%2)*30:02d}Z",
                 "period_end":f"2026-12-{(i//48)+1:02d}T{(i%48)//2:02d}:{(i%2)*30:02d}Z",
                 "forecast_intensity":100+i%20,"actual_intensity":95+i%25,"intensity_index":"low"} for i in range(96)]
        weather=[{"hour_start":f"2026-12-{(i//24)+1:02d}T{i%24:02d}:00Z","temperature_c":5.0,"wind_kmh":10.0,"precipitation_mm":0.0} for i in range(48)]
        mix=[{"period_start":"2026-12-01T00:00Z","fuel":"wind","perc":50.0}]
        fetchers={"carbon":lambda:(carbon,"fixture"),"mix":lambda:(mix,"fixture"),"weather":lambda:(weather,"fixture")}
        with tempfile.TemporaryDirectory() as d:
            s=run(out_dir=d,fetchers=fetchers)
            self.assertEqual(s["rows"]["carbon_periods"],96)
            self.assertTrue((Path(d)/"dashboard.html").exists())
            self.assertTrue((Path(d)/"daily_rollup.csv").exists())
if __name__=="__main__": unittest.main()

class Cli(unittest.TestCase):
    def test_invalid_days(self):
        from operations_cost_intelligence.cli import main
        self.assertEqual(main(["--days","99"]),2)
