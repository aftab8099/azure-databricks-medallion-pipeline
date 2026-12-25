"""Generate reproducible synthetic e-commerce data (seed 42).

This mirrors what would land in the ADLS Gen2 landing/bronze containers.
All data is synthetic. Bad rows are injected on purpose so the silver-layer
data-quality rules and quarantine can be demonstrated and tested.
"""
from __future__ import annotations

import csv
import random
from datetime import date, timedelta
from pathlib import Path

CITIES = ["Delhi", "Mumbai", "Bengaluru", "Hyderabad", "Chennai", "Pune", "Kolkata", "Jaipur"]
SEGMENTS = ["regular", "premium", "student"]
CATEGORIES = {
    "Electronics": ["Wireless Earbuds", "Smart Watch", "Bluetooth Speaker", "Laptop Stand", "USB-C Hub"],
    "Fashion": ["Running Shoes", "Cotton T-Shirt", "Denim Jacket", "Backpack", "Sunglasses"],
    "Home": ["Air Fryer", "Desk Lamp", "Water Purifier", "Bedsheet Set", "Storage Box"],
    "Beauty": ["Face Serum", "Hair Dryer", "Sunscreen", "Lipstick Set", "Moisturiser"],
    "Sports": ["Yoga Mat", "Dumbbell Set", "Cricket Bat", "Cycle Helmet", "Resistance Bands"],
    "Books": ["Python Handbook", "Data Engineering Guide", "Novel Collection", "Exam Prep Book", "Comic Pack"],
}
BRANDS = ["Nova", "UrbanKart", "PixelPro", "HomeEase", "GlowLab", "SportX"]
PAYMENTS = ["UPI", "Card", "NetBanking", "Wallet", "COD"]
RETURN_REASONS = ["damaged", "wrong_item", "size_issue", "changed_mind", "late_delivery"]

N_CUSTOMERS = 600
N_PRODUCTS = 120
N_CLEAN_ORDERS = 6000
BAD_ROWS = {
    "duplicate_order_id": 40,
    "missing_customer_id": 25,
    "negative_amount": 20,
    "invalid_order_date": 15,
    "invalid_status": 15,
    "unknown_product_id": 10,
}
START = date(2026, 1, 1)
END = date(2026, 6, 30)


def _write(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def generate(base: Path) -> dict:
    rng = random.Random(42)

    customers = [
        {
            "customer_id": f"C{1000 + i}",
            "customer_name": f"Customer {i + 1}",
            "city": rng.choice(CITIES),
            "segment": rng.choice(SEGMENTS),
            "signup_date": (START - timedelta(days=rng.randint(1, 720))).isoformat(),
            "updated_at": START.isoformat(),
        }
        for i in range(N_CUSTOMERS)
    ]

    # 80 customer updates arrive later: 65 really change city (SCD Type 2 must
    # create a new version), 15 are no-ops (same city/segment, no new version).
    updates = []
    for i in range(80):
        cust = customers[i]
        if i < 65:
            new_city = rng.choice([c for c in CITIES if c != cust["city"]])
            updates.append({
                "customer_id": cust["customer_id"], "city": new_city,
                "segment": cust["segment"], "effective_date": "2026-04-01",
            })
        else:
            updates.append({
                "customer_id": cust["customer_id"], "city": cust["city"],
                "segment": cust["segment"], "effective_date": "2026-04-01",
            })

    products = []
    cat_names = list(CATEGORIES)
    for i in range(N_PRODUCTS):
        category = cat_names[i % len(cat_names)]
        name = CATEGORIES[category][(i // len(cat_names)) % len(CATEGORIES[category])]
        products.append({
            "product_id": f"P{2000 + i}",
            "product_name": f"{name} {i + 1}",
            "category": category,
            "brand": rng.choice(BRANDS),
            "unit_price": round(rng.uniform(199, 3999), 2),
        })

    span = (END - START).days
    orders = []
    for i in range(N_CLEAN_ORDERS):
        product = rng.choice(products)
        qty = rng.choices([1, 2, 3], weights=[70, 20, 10])[0]
        price = float(product["unit_price"])
        discount = round(price * qty * rng.choice([0, 0, 0.05, 0.10, 0.15]), 2)
        shipping = rng.choice([0, 0, 49, 79, 99])
        total = round(qty * price - discount + shipping, 2)
        status = rng.choices(
            ["delivered", "shipped", "cancelled", "returned"],
            weights=[72, 10, 8, 10],
        )[0]
        orders.append({
            "order_id": f"O{100000 + i}",
            "customer_id": rng.choice(customers)["customer_id"],
            "product_id": product["product_id"],
            "order_date": (START + timedelta(days=rng.randint(0, span))).isoformat(),
            "quantity": qty,
            "unit_price": price,
            "discount_amount": discount,
            "shipping_amount": shipping,
            "total_amount": total,
            "status": status,
            "payment_method": rng.choice(PAYMENTS),
        })

    returns = []
    returned = [o for o in orders if o["status"] == "returned"]
    for i, order in enumerate(returned):
        odate = date.fromisoformat(order["order_date"])
        returns.append({
            "return_id": f"R{50000 + i}",
            "order_id": order["order_id"],
            "return_date": min(odate + timedelta(days=rng.randint(2, 14)), END + timedelta(days=14)).isoformat(),
            "reason": rng.choice(RETURN_REASONS),
            "refund_amount": order["total_amount"],
        })

    # --- deliberately injected bad rows (exact counts, tested) ---
    bad = []
    bad += [dict(o) for o in orders[: BAD_ROWS["duplicate_order_id"]]]
    for i in range(BAD_ROWS["missing_customer_id"]):
        row = dict(orders[100 + i]); row["order_id"] = f"BAD-M{i}"; row["customer_id"] = ""; bad.append(row)
    for i in range(BAD_ROWS["negative_amount"]):
        row = dict(orders[200 + i]); row["order_id"] = f"BAD-N{i}"; row["total_amount"] = -abs(float(row["total_amount"])); bad.append(row)
    for i in range(BAD_ROWS["invalid_order_date"]):
        row = dict(orders[300 + i]); row["order_id"] = f"BAD-D{i}"; row["order_date"] = "2026-13-40"; bad.append(row)
    for i in range(BAD_ROWS["invalid_status"]):
        row = dict(orders[400 + i]); row["order_id"] = f"BAD-S{i}"; row["status"] = "lost_in_space"; bad.append(row)
    for i in range(BAD_ROWS["unknown_product_id"]):
        row = dict(orders[500 + i]); row["order_id"] = f"BAD-P{i}"; row["product_id"] = "P99999"; bad.append(row)

    raw_orders = orders + bad
    rng.shuffle(raw_orders)

    landing = base / "landing"
    _write(landing / "customers.csv", customers)
    _write(landing / "customer_updates.csv", updates)
    _write(landing / "products.csv", products)
    _write(landing / "orders.csv", raw_orders)
    _write(landing / "returns.csv", returns)

    return {
        "customers": len(customers), "customer_updates": len(updates),
        "products": len(products), "raw_orders": len(raw_orders),
        "clean_orders_expected": N_CLEAN_ORDERS, "bad_rows_injected": sum(BAD_ROWS.values()),
        "returns": len(returns),
    }


if __name__ == "__main__":
    print(generate(Path("data")))
