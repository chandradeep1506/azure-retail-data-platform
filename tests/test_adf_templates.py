import json
from pathlib import Path


ROOT = Path(__file__).parents[1]


def test_adf_pipeline_has_expected_parameterised_copy_activity():
    path = ROOT / "adf" / "pipelines" / "pl_retail_batch_ingestion.json"
    pipeline = json.loads(path.read_text(encoding="utf-8"))
    props = pipeline["properties"]
    assert "fileName" in props["parameters"]
    assert props["activities"][0]["type"] == "Copy"
    assert props["activities"][0]["name"] == "Copy_orders_to_bronze"


def test_function_host_config_is_valid_json():
    path = ROOT / "function-app" / "host.json"
    config = json.loads(path.read_text(encoding="utf-8"))
    assert config["version"] == "2.0"
