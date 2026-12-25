"""Run the full medallion flow locally: landing -> bronze -> silver -> gold.

Local folders stand in for ADLS Gen2 containers / Delta tables:
  data/landing, data/bronze, data/silver, data/gold, data/quarantine
On Azure Databricks the same steps run as notebooks/01..03 writing Delta
tables in Unity Catalog. Run:  python -m src.run_pipeline
"""
from __future__ import annotations

import csv
import json
import shutil
import time
from collections import Counter
from pathlib import Path

from src.generate_data import generate
from src.transform import (
    build_scd2, gold_category_performance, gold_customer_summary,
    gold_daily_sales, gold_returns_summary, validate_orders,
)

BASE = Path("data")


def read_csv(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def main() -> dict:
    started = time.time()
    if BASE.exists():
        shutil.rmtree(BASE)
    gen = generate(BASE)

    # Bronze: raw copy, untouched (Auto Loader lands files here on Azure).
    bronze = BASE / "bronze"
    bronze.mkdir(parents=True, exist_ok=True)
    for name in ["customers.csv", "customer_updates.csv", "products.csv", "orders.csv", "returns.csv"]:
        shutil.copy(BASE / "landing" / name, bronze / name)

    customers = read_csv(bronze / "customers.csv")
    updates = read_csv(bronze / "customer_updates.csv")
    products = read_csv(bronze / "products.csv")
    raw_orders = read_csv(bronze / "orders.csv")
    returns = read_csv(bronze / "returns.csv")

    # Silver: DQ + dedup, bad rows quarantined with a reason, SCD2 dimension.
    clean, quarantine = validate_orders(
        raw_orders,
        {c["customer_id"] for c in customers},
        {p["product_id"] for p in products},
    )
    clean.sort(key=lambda r: (r["order_date"], r["order_id"]))
    dim_customer, scd2_versions = build_scd2(customers, updates)
    write_csv(BASE / "silver" / "orders_clean.csv", clean)
    write_csv(BASE / "silver" / "dim_customer_scd2.csv", dim_customer)
    write_csv(BASE / "quarantine" / "orders_quarantine.csv", quarantine)

    # Gold: business aggregates.
    daily = gold_daily_sales(clean)
    category = gold_category_performance(clean, products)
    customer_summary = gold_customer_summary(clean)
    returns_summary = gold_returns_summary(returns)
    write_csv(BASE / "gold" / "daily_sales.csv", daily)
    write_csv(BASE / "gold" / "category_performance.csv", category)
    write_csv(BASE / "gold" / "customer_rfm_summary.csv", customer_summary)
    write_csv(BASE / "gold" / "returns_summary.csv", returns_summary)

    delivered = [o for o in clean if o["status"] == "delivered"]
    revenue = round(sum(float(o["total_amount"]) for o in delivered), 2)
    summary = {
        **gen,
        "silver_orders": len(clean),
        "quarantined": len(quarantine),
        "quarantine_by_reason": dict(Counter(q["quarantine_reason"] for q in quarantine)),
        "dim_customer_rows": len(dim_customer),
        "dim_customer_current": sum(1 for r in dim_customer if r["is_current"] == "true"),
        "scd2_new_versions": scd2_versions,
        "gold_daily_rows": len(daily),
        "gold_category_rows": len(category),
        "gold_customer_rows": len(customer_summary),
        "delivered_orders": len(delivered),
        "delivered_revenue_inr": revenue,
        "avg_order_value_inr": round(revenue / len(delivered), 2),
        "top_category": category[0]["category"],
        "top_category_revenue_inr": category[0]["delivered_revenue"],
        "rfm_segments": dict(Counter(r["rfm_segment"] for r in customer_summary)),
        "runtime_seconds": round(time.time() - started, 2),
        "status": "SUCCESS",
    }
    (BASE / "run_log.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    (BASE / "gold" / "analytics_summary.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    return summary


if __name__ == "__main__":
    main()
