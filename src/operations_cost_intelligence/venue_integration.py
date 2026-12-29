"""Venue ticketing, EPOS and CRM integration layer.

This module demonstrates the integration pattern used between venue
business systems: validate each source against a schema, deduplicate,
reconcile customers across ticketing, EPOS (electronic point of sale)
and CRM (customer relationship management), queue exceptions for a
human owner, and publish BI-ready summaries.

Honest limits: the bundled demo records are synthetic and labelled as
such in every output. This is not Momentus, Kappture or any real venue
system, it holds no real customer data, and it makes no claim about a
live venue deployment. Real use would replace ``demo_records`` with
authenticated API or file extracts from the system owners, with data
protection review before any personal data is processed.
"""

from __future__ import annotations

import csv
import html
import json
import math
import random
from collections import defaultdict
from pathlib import Path
from typing import Any, Iterable

LIMITATIONS = (
    "Synthetic demo data only. This is not Momentus, Kappture or a real "
    "venue system, holds no real customer data, and is not a live venue "
    "deployment."
)

_TICKETING_FIELDS = {"order_id", "event_id", "customer_id", "tickets", "gross_gbp", "status"}
_EPOS_FIELDS = {"transaction_id", "till_id", "customer_id", "amount_gbp", "category"}
_CRM_FIELDS = {"customer_id", "segment", "marketing_consent"}


class VenueDataError(ValueError):
    """Raised when a source payload drifts from its expected schema."""


def _check_source(name: str, records: Any, fields: set[str]) -> list[dict[str, Any]]:
    if not isinstance(records, list):
        raise VenueDataError(f"{name} source must be a list of records")
    for record in records:
        if not isinstance(record, dict) or not fields.issubset(record):
            missing = sorted(fields - set(record)) if isinstance(record, dict) else sorted(fields)
            raise VenueDataError(f"{name} record missing fields: {', '.join(missing)}")
        for field, value in record.items():
            if isinstance(value, float) and not math.isfinite(value):
                raise VenueDataError(f"{name} field {field} must be finite")
            if field in {"tickets"} and not isinstance(value, int):
                raise VenueDataError(f"{name} field {field} must be an integer")
            if field in {"gross_gbp", "amount_gbp"} and not isinstance(value, (int, float)):
                raise VenueDataError(f"{name} field {field} must be a number")
            if field.endswith("_id") and value is not None and not isinstance(value, str):
                raise VenueDataError(f"{name} field {field} must be a string")
    return records


def _money(value: float) -> float:
    return round(float(value), 2)


def reconcile(
    ticketing: Iterable[dict[str, Any]],
    epos: Iterable[dict[str, Any]],
    crm: Iterable[dict[str, Any]],
) -> dict[str, Any]:
    """Validate, deduplicate and reconcile the three venue sources.

    Refunded orders are excluded from revenue and tickets sold.
    Duplicate and invalid records go to the exception queue instead of
    being silently counted twice or dropped without a trace.
    """
    ticketing = _check_source("ticketing", list(ticketing), _TICKETING_FIELDS)
    epos = _check_source("epos", list(epos), _EPOS_FIELDS)
    crm = _check_source("crm", list(crm), _CRM_FIELDS)

    exceptions: list[dict[str, str]] = []

    def flag(source: str, record_id: str, reason: str, detail: str) -> None:
        exceptions.append(
            {"source": source, "record_id": str(record_id), "reason": reason, "detail": detail}
        )

    crm_by_id: dict[str, dict[str, Any]] = {}
    for record in crm:
        customer_id = record["customer_id"]
        if customer_id in crm_by_id:
            flag("crm", customer_id, "duplicate_customer_id", "later CRM record ignored")
            continue
        crm_by_id[customer_id] = record

    seen_orders: set[str] = set()
    ticketing_revenue = 0.0
    tickets_sold = 0
    paid_orders = 0
    by_event: dict[str, dict[str, float]] = defaultdict(
        lambda: {"orders": 0, "tickets": 0, "revenue_gbp": 0.0}
    )
    ticketing_customers: set[str] = set()
    for record in ticketing:
        order_id = record["order_id"]
        if order_id in seen_orders:
            flag("ticketing", order_id, "duplicate_order_id", "duplicate order excluded from totals")
            continue
        seen_orders.add(order_id)
        if record["tickets"] <= 0 or record["gross_gbp"] < 0:
            flag("ticketing", order_id, "invalid_ticketing_record", "tickets must be positive and gross must not be negative")
            continue
        if record["status"] == "refunded":
            continue
        if record["status"] != "paid":
            flag("ticketing", order_id, "unknown_ticketing_status", f"status {record['status']} is not paid or refunded")
            continue
        paid_orders += 1
        tickets_sold += int(record["tickets"])
        ticketing_revenue += float(record["gross_gbp"])
        event = by_event[record["event_id"]]
        event["orders"] += 1
        event["tickets"] += int(record["tickets"])
        event["revenue_gbp"] += float(record["gross_gbp"])
        customer_id = record["customer_id"]
        if customer_id:
            ticketing_customers.add(customer_id)
            if customer_id not in crm_by_id:
                flag("ticketing", order_id, "ticketing_customer_not_in_crm", f"customer {customer_id} has no CRM record")

    seen_transactions: set[str] = set()
    epos_revenue = 0.0
    by_till: dict[str, dict[str, float]] = defaultdict(
        lambda: {"transactions": 0, "revenue_gbp": 0.0}
    )
    epos_customers: set[str] = set()
    for record in epos:
        transaction_id = record["transaction_id"]
        if transaction_id in seen_transactions:
            flag("epos", transaction_id, "duplicate_transaction_id", "duplicate transaction excluded from totals")
            continue
        seen_transactions.add(transaction_id)
        if record["amount_gbp"] < 0:
            flag("epos", transaction_id, "invalid_epos_record", "amount must not be negative")
            continue
        epos_revenue += float(record["amount_gbp"])
        till = by_till[record["till_id"]]
        till["transactions"] += 1
        till["revenue_gbp"] += float(record["amount_gbp"])
        customer_id = record["customer_id"]
        if customer_id:
            epos_customers.add(customer_id)
            if customer_id not in crm_by_id:
                flag("epos", transaction_id, "epos_customer_not_in_crm", f"customer {customer_id} has no CRM record")

    matched = ticketing_customers & epos_customers & set(crm_by_id)
    by_segment: dict[str, int] = defaultdict(int)
    for customer_id in matched:
        by_segment[str(crm_by_id[customer_id]["segment"])] += 1

    summary = {
        "synthetic_demo_data": True,
        "limitations": LIMITATIONS,
        "ticketing_orders": paid_orders,
        "tickets_sold": tickets_sold,
        "ticketing_revenue_gbp": _money(ticketing_revenue),
        "epos_transactions": sum(int(t["transactions"]) for t in by_till.values()),
        "epos_revenue_gbp": _money(epos_revenue),
        "crm_customers": len(crm_by_id),
        "matched_customers": len(matched),
        "exceptions": len(exceptions),
    }
    return {
        "summary": summary,
        "exceptions": exceptions,
        "by_event": [
            {"event_id": event_id, **{k: (_money(v) if k == "revenue_gbp" else int(v)) for k, v in values.items()}}
            for event_id, values in sorted(by_event.items())
        ],
        "by_till": [
            {"till_id": till_id, "transactions": int(values["transactions"]), "revenue_gbp": _money(values["revenue_gbp"])}
            for till_id, values in sorted(by_till.items())
        ],
        "matched_by_segment": dict(sorted(by_segment.items())),
    }


def demo_records(seed: int = 7) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Deterministic synthetic records with planted reconciliation faults."""
    rng = random.Random(seed)
    crm = [
        {
            "customer_id": f"C{index:03d}",
            "segment": rng.choice(["member", "guest", "corporate"]),
            "marketing_consent": rng.random() > 0.4,
        }
        for index in range(1, 41)
    ]
    ticketing = []
    for index in range(1, 61):
        tickets = rng.randint(1, 4)
        ticketing.append(
            {
                "order_id": f"T{index:03d}",
                "event_id": rng.choice(["EVT-CONCERT", "EVT-CONFERENCE", "EVT-EXHIBITION"]),
                "customer_id": f"C{rng.randint(1, 40):03d}",
                "tickets": tickets,
                "gross_gbp": _money(tickets * rng.choice([25.0, 40.0, 55.0])),
                "status": "refunded" if index % 17 == 0 else "paid",
            }
        )
    # Planted faults: one duplicate order and one customer missing from CRM.
    ticketing.append(dict(ticketing[0]))
    ticketing.append(
        {"order_id": "T999", "event_id": "EVT-CONCERT", "customer_id": "C999",
         "tickets": 2, "gross_gbp": 80.0, "status": "paid"}
    )
    epos = []
    for index in range(1, 81):
        epos.append(
            {
                "transaction_id": f"P{index:03d}",
                "till_id": f"TILL-{rng.randint(1, 8):02d}",
                "customer_id": f"C{rng.randint(1, 40):03d}" if rng.random() > 0.3 else None,
                "amount_gbp": _money(rng.uniform(4.0, 60.0)),
                "category": rng.choice(["food", "drink", "retail"]),
            }
        )
    epos.append(
        {"transaction_id": "P999", "till_id": "TILL-01", "customer_id": "C998",
         "amount_gbp": 15.0, "category": "food"}
    )
    return ticketing, epos, crm


def write_outputs(result: dict[str, Any], out_dir: str | Path) -> list[Path]:
    """Write BI-ready summary, exception queue, event table and dashboard."""
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    paths: list[Path] = []

    summary_path = out / "venue_summary.json"
    summary_path.write_text(json.dumps(result["summary"], indent=2) + "\n", encoding="utf-8")
    paths.append(summary_path)

    exceptions_path = out / "venue_exceptions.csv"
    with exceptions_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=["synthetic_demo_data", "source", "record_id", "reason", "detail"])
        writer.writeheader()
        writer.writerows({**row, "synthetic_demo_data": True} for row in result["exceptions"])
    paths.append(exceptions_path)

    event_path = out / "venue_bi_by_event.csv"
    with event_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=["synthetic_demo_data", "event_id", "orders", "tickets", "revenue_gbp"])
        writer.writeheader()
        writer.writerows({**row, "synthetic_demo_data": True} for row in result["by_event"])
    paths.append(event_path)

    summary = result["summary"]
    rows = "".join(
        f"<tr><td>{html.escape(str(row['event_id']))}</td><td>{row['orders']}</td>"
        f"<td>{row['tickets']}</td><td>{row['revenue_gbp']:.2f}</td></tr>"
        for row in result["by_event"]
    )
    dashboard_path = out / "venue_dashboard.html"
    dashboard_path.write_text(
        "<!DOCTYPE html>\n<html lang=\"en\"><head><meta charset=\"utf-8\">"
        "<title>Venue integration demo</title></head><body>"
        "<h1>Venue ticketing, EPOS and CRM reconciliation</h1>"
        f"<p><strong>Synthetic demo data.</strong> {html.escape(LIMITATIONS)}</p>"
        f"<p>Ticketing revenue GBP {summary['ticketing_revenue_gbp']:.2f} from "
        f"{summary['ticketing_orders']} paid orders and {summary['tickets_sold']} tickets. "
        f"EPOS revenue GBP {summary['epos_revenue_gbp']:.2f}. "
        f"Matched customers {summary['matched_customers']} of {summary['crm_customers']} CRM records. "
        f"Exceptions queued for review: {summary['exceptions']}.</p>"
        "<table><thead><tr><th>Event</th><th>Orders</th><th>Tickets</th>"
        "<th>Revenue GBP</th></tr></thead>"
        f"<tbody>{rows}</tbody></table></body></html>\n",
        encoding="utf-8",
    )
    paths.append(dashboard_path)
    return paths


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Run the synthetic venue integration demo")
    parser.add_argument("--out", default="outputs-venue")
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args(argv)
    result = reconcile(*demo_records(seed=args.seed))
    for path in write_outputs(result, args.out):
        print(path)
    print(json.dumps(result["summary"], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
