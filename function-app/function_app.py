"""Azure Functions Python v2 HTTP endpoint writing an idempotent inventory projection.

Uses managed identity via DefaultAzureCredential. Configure app settings in Azure;
do not store credentials in source control.
"""
import json
import logging
import os

import azure.functions as func
from azure.cosmos import CosmosClient
from azure.identity import DefaultAzureCredential

app = func.FunctionApp(http_auth_level=func.AuthLevel.FUNCTION)

_client = None
_container = None


def get_container():
    global _client, _container
    if _container is None:
        endpoint = os.environ["COSMOS_ENDPOINT"]
        database_name = os.environ["COSMOS_DATABASE"]
        container_name = os.environ["COSMOS_CONTAINER"]
        credential = DefaultAzureCredential()
        _client = CosmosClient(endpoint, credential=credential)
        _container = _client.get_database_client(database_name).get_container_client(container_name)
    return _container


@app.route(route="inventory/{store_id}/{sku}", methods=["PUT"])
def upsert_inventory(req: func.HttpRequest) -> func.HttpResponse:
    store_id = req.route_params.get("store_id", "").strip()
    sku = req.route_params.get("sku", "").strip()
    correlation_id = req.headers.get("x-correlation-id", "not-provided")

    try:
        body = req.get_json()
    except ValueError:
        return func.HttpResponse(
            json.dumps({"error": "Request body must be valid JSON", "correlationId": correlation_id}),
            status_code=400, mimetype="application/json"
        )

    quantity = body.get("availableQuantity")
    source_version = body.get("sourceVersion")

    if not store_id or not sku or not isinstance(quantity, int) or quantity < 0 or not source_version:
        return func.HttpResponse(
            json.dumps({"error": "storeId, sku, non-negative integer availableQuantity and sourceVersion are required"}),
            status_code=400, mimetype="application/json"
        )

    # The container partition key must be configured as /storeId for this sample.
    document = {
        "id": f"{store_id}_{sku}",
        "storeId": store_id,
        "sku": sku,
        "availableQuantity": quantity,
        "sourceVersion": source_version
    }

    try:
        saved = get_container().upsert_item(document)
        logging.info("Inventory projection upserted; correlation_id=%s", correlation_id)
        return func.HttpResponse(
            json.dumps({"id": saved["id"], "storeId": store_id, "sku": sku, "status": "upserted"}),
            status_code=200, mimetype="application/json"
        )
    except Exception:
        logging.exception("Cosmos DB upsert failed; correlation_id=%s", correlation_id)
        return func.HttpResponse(
            json.dumps({"error": "Unable to update inventory projection", "correlationId": correlation_id}),
            status_code=500, mimetype="application/json"
        )
