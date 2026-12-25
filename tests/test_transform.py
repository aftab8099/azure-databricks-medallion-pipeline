from src.transform import build_scd2, validate_orders

CUSTOMERS = {"C1", "C2"}
PRODUCTS = {"P1"}


def order(**kw):
    base = {
        "order_id": "O1", "customer_id": "C1", "product_id": "P1",
        "order_date": "2026-02-01", "quantity": "1", "total_amount": "500.0",
        "status": "delivered",
    }
    base.update(kw)
    return base


def test_clean_order_passes():
    clean, quar = validate_orders([order()], CUSTOMERS, PRODUCTS)
    assert len(clean) == 1 and quar == []


def test_duplicate_quarantined_second_copy_only():
    clean, quar = validate_orders([order(), order()], CUSTOMERS, PRODUCTS)
    assert len(clean) == 1
    assert quar[0]["quarantine_reason"] == "duplicate_order_id"


def test_missing_customer():
    _, quar = validate_orders([order(customer_id="")], CUSTOMERS, PRODUCTS)
    assert quar[0]["quarantine_reason"] == "missing_customer_id"


def test_unknown_customer_and_product():
    _, q1 = validate_orders([order(customer_id="C9")], CUSTOMERS, PRODUCTS)
    _, q2 = validate_orders([order(product_id="P9")], CUSTOMERS, PRODUCTS)
    assert q1[0]["quarantine_reason"] == "unknown_customer_id"
    assert q2[0]["quarantine_reason"] == "unknown_product_id"


def test_invalid_date_status_amount():
    _, q1 = validate_orders([order(order_date="2026-13-40")], CUSTOMERS, PRODUCTS)
    _, q2 = validate_orders([order(status="lost")], CUSTOMERS, PRODUCTS)
    _, q3 = validate_orders([order(total_amount="-5")], CUSTOMERS, PRODUCTS)
    assert q1[0]["quarantine_reason"] == "invalid_order_date"
    assert q2[0]["quarantine_reason"] == "invalid_status"
    assert q3[0]["quarantine_reason"] == "negative_amount"


def test_every_row_accounted_for():
    rows = [order(), order(), order(order_id="O2", customer_id="")]
    clean, quar = validate_orders(rows, CUSTOMERS, PRODUCTS)
    assert len(clean) + len(quar) == len(rows)


def _customers():
    return [
        {"customer_id": "C1", "customer_name": "A", "city": "Delhi",
         "segment": "regular", "updated_at": "2026-01-01"},
        {"customer_id": "C2", "customer_name": "B", "city": "Pune",
         "segment": "premium", "updated_at": "2026-01-01"},
    ]


def test_scd2_city_change_creates_version_and_expires_old():
    updates = [{"customer_id": "C1", "city": "Mumbai", "segment": "regular",
                "effective_date": "2026-04-01"}]
    dim, created = build_scd2(_customers(), updates)
    assert created == 1 and len(dim) == 3
    c1 = sorted([r for r in dim if r["customer_id"] == "C1"],
                key=lambda r: r["effective_start"])
    assert c1[0]["city"] == "Delhi" and c1[0]["is_current"] == "false"
    assert c1[0]["effective_end"] == "2026-03-31"
    assert c1[1]["city"] == "Mumbai" and c1[1]["is_current"] == "true"
    assert c1[1]["effective_end"] == "9999-12-31"


def test_scd2_noop_update_creates_nothing():
    updates = [{"customer_id": "C1", "city": "Delhi", "segment": "regular",
                "effective_date": "2026-04-01"}]
    dim, created = build_scd2(_customers(), updates)
    assert created == 0 and len(dim) == 2


def test_scd2_one_current_row_per_customer():
    updates = [
        {"customer_id": "C1", "city": "Mumbai", "segment": "premium",
         "effective_date": "2026-04-01"},
        {"customer_id": "C1", "city": "Jaipur", "segment": "premium",
         "effective_date": "2026-05-01"},
    ]
    dim, created = build_scd2(_customers(), updates)
    assert created == 2
    current = [r for r in dim if r["is_current"] == "true"]
    assert len(current) == 2  # C1 latest + C2
    assert [r for r in current if r["customer_id"] == "C1"][0]["city"] == "Jaipur"
