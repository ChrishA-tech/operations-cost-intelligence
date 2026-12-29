import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))

from operations_cost_intelligence.venue_integration import (
    VenueDataError,
    demo_records,
    reconcile,
    write_outputs,
)


def sample():
    ticketing = [
        {"order_id": "T1", "event_id": "E1", "customer_id": "C1", "tickets": 2, "gross_gbp": 80.0, "status": "paid"},
        {"order_id": "T2", "event_id": "E1", "customer_id": "C9", "tickets": 1, "gross_gbp": 40.0, "status": "paid"},
        {"order_id": "T2", "event_id": "E1", "customer_id": "C9", "tickets": 1, "gross_gbp": 40.0, "status": "paid"},
        {"order_id": "T3", "event_id": "E2", "customer_id": "C1", "tickets": 1, "gross_gbp": 50.0, "status": "refunded"},
        {"order_id": "T4", "event_id": "E2", "customer_id": "C1", "tickets": 0, "gross_gbp": -5.0, "status": "paid"},
    ]
    epos = [
        {"transaction_id": "P1", "till_id": "TILL-01", "customer_id": "C1", "amount_gbp": 12.5, "category": "food"},
        {"transaction_id": "P2", "till_id": "TILL-02", "customer_id": None, "amount_gbp": 7.5, "category": "retail"},
        {"transaction_id": "P3", "till_id": "TILL-02", "customer_id": "C8", "amount_gbp": 9.0, "category": "food"},
    ]
    crm = [
        {"customer_id": "C1", "segment": "member", "marketing_consent": True},
        {"customer_id": "C2", "segment": "guest", "marketing_consent": False},
    ]
    return ticketing, epos, crm


class VenueIntegration(unittest.TestCase):
    def test_reconcile_totals_and_exceptions(self):
        result = reconcile(*sample())
        self.assertEqual(result["summary"]["ticketing_revenue_gbp"], 120.0)
        self.assertEqual(result["summary"]["epos_revenue_gbp"], 29.0)
        self.assertEqual(result["summary"]["tickets_sold"], 3)
        self.assertEqual(result["summary"]["matched_customers"], 1)
        reasons = {row["reason"] for row in result["exceptions"]}
        self.assertIn("duplicate_order_id", reasons)
        self.assertIn("ticketing_customer_not_in_crm", reasons)
        self.assertIn("epos_customer_not_in_crm", reasons)
        self.assertIn("invalid_ticketing_record", reasons)
        self.assertTrue(result["summary"]["synthetic_demo_data"])
        self.assertIn("not Momentus", result["summary"]["limitations"])

    def test_schema_drift_fails_loudly(self):
        with self.assertRaises(VenueDataError):
            reconcile("not-a-list", [], [])
        with self.assertRaises(VenueDataError):
            reconcile([{"order_id": "T1"}], [], [])

    def test_demo_records_are_deterministic_and_labelled(self):
        first = demo_records(seed=7)
        second = demo_records(seed=7)
        self.assertEqual(first, second)
        result = reconcile(*first)
        self.assertGreater(result["summary"]["ticketing_orders"], 0)
        self.assertGreater(len(result["exceptions"]), 0)

    def test_write_outputs(self):
        with tempfile.TemporaryDirectory() as directory:
            paths = write_outputs(reconcile(*sample()), directory)
            for name in ("venue_summary.json", "venue_exceptions.csv", "venue_bi_by_event.csv", "venue_dashboard.html"):
                self.assertTrue((Path(directory) / name).exists(), name)
            summary = json.loads((Path(directory) / "venue_summary.json").read_text())
            self.assertEqual(summary["ticketing_revenue_gbp"], 120.0)
            self.assertIn("Synthetic demo data", (Path(directory) / "venue_dashboard.html").read_text())
            self.assertEqual(len(paths), 4)


class VenueHardening(unittest.TestCase):
    def test_unknown_status_queued(self):
        ticketing, epos, crm = sample()
        ticketing.append({"order_id": "T9", "event_id": "E1", "customer_id": "C1", "tickets": 1, "gross_gbp": 10.0, "status": "chargeback"})
        reasons = {row["reason"] for row in reconcile(ticketing, epos, crm)["exceptions"]}
        self.assertIn("unknown_ticketing_status", reasons)

    def test_type_and_finiteness_validation(self):
        ticketing, epos, crm = sample()
        bad = [dict(ticketing[0], tickets=2.5)]
        with self.assertRaises(VenueDataError):
            reconcile(bad, epos, crm)
        bad = [dict(ticketing[0], gross_gbp=float("nan"))]
        with self.assertRaises(VenueDataError):
            reconcile(bad, epos, crm)

    def test_csv_outputs_labelled_synthetic(self):
        with tempfile.TemporaryDirectory() as directory:
            write_outputs(reconcile(*sample()), directory)
            self.assertIn("synthetic_demo_data", (Path(directory) / "venue_exceptions.csv").read_text())
            self.assertIn("synthetic_demo_data", (Path(directory) / "venue_bi_by_event.csv").read_text())

if __name__ == "__main__":
    unittest.main()
