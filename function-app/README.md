# Azure Functions + Cosmos DB

This Python Functions v2 HTTP sample upserts an inventory projection into Cosmos DB using `DefaultAzureCredential`.

## Configure
- Create a Cosmos DB database and container.
- Set the container partition key to `/storeId`.
- Configure Function App settings: `COSMOS_ENDPOINT`, `COSMOS_DATABASE`, `COSMOS_CONTAINER`.
- Enable a managed identity for the Function App.
- Grant the identity the minimum Cosmos DB data-plane role required for item writes.
- Install dependencies from `requirements.txt` and deploy with the supported Functions Python runtime.

## Local development
Copy `local.settings.sample.json` to `local.settings.json`, set a test endpoint and use an approved local developer identity. Do not commit local.settings.json.

## Production hardening
- Validate source version ordering to prevent stale events overwriting newer inventory.
- Add request authentication/authorisation, throttling and input size limits.
- Add idempotency and conflict handling according to business event semantics.
- Use structured logs with correlation IDs, but never log secrets or full sensitive payloads.
- Add unit tests and integration tests against a non-production Cosmos DB account.
