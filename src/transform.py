"""Silver/gold logic mirrored 1:1 by the Databricks notebooks.

Locally this runs on the Python standard library only (no PySpark/Delta on
this machine). Every function here has a PySpark equivalent in notebooks/:
  validate_orders  -> window-function dedup + DQ flags + quarantine split
  build_scd2       -> Delta MERGE (expire changed rows, insert new versions)
  gold_*           -> Spark SQL / DataFrame groupBy aggregates
"""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import date

VALID_STATUSES = {"delivered", "shipped", "cancelled", "returned"}


def _is_date(value: str) -> bool:
    try:
        date.fromisoformat(value)
        return True
    except (ValueError, TypeError):
        return False


def validate_orders(rows, customer_ids, product_ids):
    """Split raw orders into (clean, quarantine). First failing rule wins,
    so every quarantined row carries exactly one reason code."""
    clean, quarantine, seen = [], [], set()
    for row in rows:
        reason = None
        if not row.get("customer_id"):
            reason = "missing_customer_id"
        elif row.get("customer_id") not in customer_ids:
            reason = "unknown_customer_id"
        elif row.get("product_id") not in product_ids:
            reason = "unknown_product_id"
        elif not _is_date(row.get("order_date", "")):
            reason = "invalid_order_date"
        elif row.get("status") not in VALID_STATUSES:
            reason = "invalid_status"
        elif float(row["quantity"]) <= 0 or float(row["total_amount"]) <= 0:
            reason = "negative_amount"
        elif row["order_id"] in seen:
            reason = "duplicate_order_id"
        if reason:
            quarantine.append({**row, "quarantine_reason": reason})
        else:
            seen.add(row["order_id"])
            clean.append(row)
    return clean, quarantine


def build_scd2(customers, updates):
    """SCD Type 2 customer dimension.

    Initial load: one current row per customer from signup/2026-01-01.
    An update that changes city or segment expires the current row
    (effective_end = day before, is_current=false) and inserts a new
    version. A no-op update creates nothing. History is never overwritten.
    """
    dim = []
    current = {}
    for c in customers:
        row = {
            "customer_id": c["customer_id"], "customer_name": c["customer_name"],
            "city": c["city"], "segment": c["segment"],
            "effective_start": c["updated_at"], "effective_end": "9999-12-31",
            "is_current": "true",
        }
        dim.append(row)
        current[c["customer_id"]] = row

    versions_created = 0
    for u in updates:
        cur = current[u["customer_id"]]
        if cur["city"] == u["city"] and cur["segment"] == u["segment"]:
            continue  # no-op update: no new version
        eff = date.fromisoformat(u["effective_date"])
        cur["effective_end"] = date.fromordinal(eff.toordinal() - 1).isoformat()
        cur["is_current"] = "false"
        new_row = {
            "customer_id": u["customer_id"], "customer_name": cur["customer_name"],
            "city": u["city"], "segment": u["segment"],
            "effective_start": u["effective_date"], "effective_end": "9999-12-31",
            "is_current": "true",
        }
        dim.append(new_row)
        current[u["customer_id"]] = new_row
        versions_created += 1
    return dim, versions_created


def gold_daily_sales(orders):
    by_day = defaultdict(list)
    for o in orders:
        by_day[o["order_date"]].append(o)
    out = []
    for day in sorted(by_day):
        rows = by_day[day]
        delivered = [r for r in rows if r["status"] == "delivered"]
        revenue = round(sum(float(r["total_amount"]) for r in delivered), 2)
        out.append({
            "order_date": day, "total_orders": len(rows),
            "delivered_orders": len(delivered),
            "cancelled_orders": sum(1 for r in rows if r["status"] == "cancelled"),
            "returned_orders": sum(1 for r in rows if r["status"] == "returned"),
            "delivered_revenue": revenue,
            "avg_order_value": round(revenue / len(delivered), 2) if delivered else 0,
        })
    return out


def gold_category_performance(orders, products):
    cat = {p["product_id"]: p["category"] for p in products}
    agg = defaultdict(lambda: {"orders": 0, "delivered": 0, "revenue": 0.0, "returned": 0})
    for o in orders:
        a = agg[cat[o["product_id"]]]
        a["orders"] += 1
        if o["status"] == "delivered":
            a["delivered"] += 1
            a["revenue"] += float(o["total_amount"])
        if o["status"] == "returned":
            a["returned"] += 1
    return [
        {
            "category": name, "total_orders": a["orders"],
            "delivered_orders": a["delivered"],
            "delivered_revenue": round(a["revenue"], 2),
            "return_rate_pct": round(100 * a["returned"] / a["orders"], 2),
        }
        for name, a in sorted(agg.items(), key=lambda kv: -kv[1]["revenue"])
    ]


def gold_customer_summary(orders):
    """RFM-style summary over delivered orders."""
    delivered = [o for o in orders if o["status"] == "delivered"]
    max_date = max(date.fromisoformat(o["order_date"]) for o in delivered)
    by_cust = defaultdict(list)
    for o in delivered:
        by_cust[o["customer_id"]].append(o)
    out = []
    for cid, rows in by_cust.items():
        last = max(date.fromisoformat(r["order_date"]) for r in rows)
        monetary = round(sum(float(r["total_amount"]) for r in rows), 2)
        frequency = len(rows)
        recency = (max_date - last).days
        if frequency >= 10 and monetary >= 20000:
            segment = "champion"
        elif recency > 120:
            segment = "at_risk"
        elif frequency >= 5:
            segment = "loyal"
        else:
            segment = "regular"
        out.append({
            "customer_id": cid, "recency_days": recency, "frequency": frequency,
            "monetary": monetary, "rfm_segment": segment,
        })
    return sorted(out, key=lambda r: -r["monetary"])


def gold_returns_summary(returns):
    counts = Counter(r["reason"] for r in returns)
    refunds = defaultdict(float)
    for r in returns:
        refunds[r["reason"]] += float(r["refund_amount"])
    return [
        {"reason": reason, "returns": counts[reason],
         "refund_amount": round(refunds[reason], 2)}
        for reason in sorted(counts, key=lambda k: -counts[k])
    ]
