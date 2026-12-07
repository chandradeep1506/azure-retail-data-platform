import csv
from pathlib import Path


def test_sample_orders_have_expected_columns_and_values():
    path = Path(__file__).parents[1] / "sample-data" / "retail_orders.csv"
    with path.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))

    assert rows
    assert {"order_id", "order_timestamp", "sku", "quantity", "unit_price"} <= set(rows[0])
    assert all(row["order_id"] for row in rows)
    assert any(int(row["quantity"]) <= 0 for row in rows)  # invalid row exercises quarantine rules
