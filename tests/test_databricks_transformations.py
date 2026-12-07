"""Local Spark tests; install requirements-databricks-tests.txt to run them."""
from datetime import datetime
from pathlib import Path
import sys

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).parents[1] / "databricks"))
from retail_transformations import build_gold, build_silver


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("retail-transform-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def source_rows(spark):
    schema = (
        "order_id string, customer_id string, store_id string, sku string, "
        "quantity string, unit_price string, order_timestamp string, currency string, "
        "_ingested_at_utc timestamp, _source_file string"
    )
    rows = [
        ("O-1", "C-1", "S-1", "sku-a", "2", "10.00", "2026-01-02 10:00:00", "INR",
         datetime(2026, 1, 2, 10, 1), "file-a.csv"),
        ("O-1", "C-1", "S-1", "sku-a", "3", "10.00", "2026-01-02 11:00:00", "INR",
         datetime(2026, 1, 2, 11, 1), "file-b.csv"),
        ("O-2", "C-2", "S-1", "sku-b", "0", "5.00", "2026-01-02 12:00:00", "INR",
         datetime(2026, 1, 2, 12, 1), "file-a.csv"),
    ]
    return spark.createDataFrame(rows, schema)


def test_silver_validates_quarantines_and_deduplicates(spark, source_rows):
    silver, rejected = build_silver(source_rows)

    assert silver.count() == 1
    row = silver.first()
    assert row.order_id == "O-1"
    assert row.sku == "SKU-A"
    assert row.quantity == 3
    assert str(row.net_amount) == "30.00"

    assert rejected.count() == 1
    assert rejected.first().rejection_reason == "INVALID_QUANTITY"


def test_gold_aggregates_daily_store_sku_sales(spark, source_rows):
    silver, _ = build_silver(source_rows)
    gold = build_gold(silver)

    assert gold.count() == 1
    row = gold.first()
    assert row.store_id == "S-1"
    assert row.sku == "SKU-A"
    assert row.units_sold == 3
    assert str(row.gross_sales) == "30.00"
    assert row.order_count == 1
