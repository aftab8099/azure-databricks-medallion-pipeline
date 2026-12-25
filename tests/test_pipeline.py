import json
from pathlib import Path

from src.generate_data import BAD_ROWS, generate
from src.transform import (
    build_scd2, gold_category_performance, gold_customer_summary,
    gold_daily_sales, validate_orders,
)


def _load(tmp_path):
    import csv
    summary = generate(tmp_path)
    def read(name):
        with (tmp_path / "landing" / name).open(newline="", encoding="utf-8") as f:
            return list(csv.DictReader(f))
    return summary, read


def test_generation_counts(tmp_path):
    summary, _ = _load(tmp_path)
    assert summary["raw_orders"] == 6125
    assert summary["bad_rows_injected"] == 125
    assert summary["customers"] == 600


def test_silver_and_quarantine_counts(tmp_path):
    _, read = _load(tmp_path)
    customers, products, orders = read("customers.csv"), read("products.csv"), read("orders.csv")
    clean, quar = validate_orders(
        orders, {c["customer_id"] for c in customers}, {p["product_id"] for p in products})
    assert len(clean) == 6000
    assert len(quar) == 125
    from collections import Counter
    assert Counter(q["quarantine_reason"] for q in quar) == Counter(BAD_ROWS)


def test_scd2_end_to_end_counts(tmp_path):
    _, read = _load(tmp_path)
    dim, created = build_scd2(read("customers.csv"), read("customer_updates.csv"))
    assert created == 65
    assert len(dim) == 665
    assert sum(1 for r in dim if r["is_current"] == "true") == 600


def test_gold_aggregates_reconcile(tmp_path):
    _, read = _load(tmp_path)
    customers, products, orders = read("customers.csv"), read("products.csv"), read("orders.csv")
    clean, _ = validate_orders(
        orders, {c["customer_id"] for c in customers}, {p["product_id"] for p in products})
    daily = gold_daily_sales(clean)
    category = gold_category_performance(clean, products)
    rfm = gold_customer_summary(clean)
    delivered_revenue = round(sum(
        float(o["total_amount"]) for o in clean if o["status"] == "delivered"), 2)
    assert len(daily) == 181
    assert round(sum(d["delivered_revenue"] for d in daily), 2) == delivered_revenue
    assert round(sum(c["delivered_revenue"] for c in category), 2) == delivered_revenue
    assert len(category) == 6
    assert len(rfm) == 600
    assert round(sum(r["monetary"] for r in rfm), 2) == delivered_revenue


def test_job_definition_is_valid_and_paused():
    path = Path(__file__).parent.parent / "azure" / "databricks" / "job_definition.json"
    job = json.loads(path.read_text(encoding="utf-8"))
    assert job["schedule"]["pause_status"] == "PAUSED"
    assert [t["task_key"] for t in job["tasks"]] == [
        "01_bronze_ingest", "02_silver_transform", "03_gold_aggregates"]
