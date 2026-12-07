# Deployment Guide

## 1. Local validation
Use Python 3.10+ (CI currently uses 3.11).

```bash
python -m venv .venv
# Activate the environment for your shell
python -m pip install -r requirements.txt
python -m pytest -q
python -m compileall -q databricks function-app
```

Install Function-specific dependencies separately when developing the Function App:

```bash
python -m pip install -r function-app/requirements.txt
```

## 2. Azure Data Factory
Import the pipeline and datasets from `adf/` into a development factory. Create the referenced linked services and configure managed identity, networking and access. Validate the generated JSON and run a small synthetic copy before enabling a trigger.

## 3. Azure Databricks
Create the catalog/schemas and landing Volume. Configure job parameters and run notebooks in the order listed in `databricks/README.md`. Use a non-production workspace first.

## 4. Event Hubs
Create a test namespace and entity, configure supported Kafka endpoint/authentication settings, then provide secure runtime configuration to the streaming job. Verify checkpoint persistence, replay behaviour and consumer lag.

## 5. Azure Functions and Cosmos DB
Create a Function App and Cosmos DB container with partition key `/storeId`. Enable managed identity and grant data-plane write permission. Configure app settings in the Function App configuration; do not commit secrets or local settings.

## 6. CI/CD
The root `azure-pipelines.yml` validates Python syntax, unit tests and JSON templates. It does not deploy cloud resources. Add environment-specific deployment stages only after defining service connections, approvals, variable groups/Key Vault integration and IaC state strategy.

## 7. Release checklist
- [ ] Resource names, regions, SKUs and network topology reviewed.
- [ ] Managed identities and least-privilege permissions tested.
- [ ] Secrets stored in Key Vault or secure pipeline variables.
- [ ] ADF linked services and dataset references validated.
- [ ] Databricks job parameters, Unity Catalog grants and checkpoint paths validated.
- [ ] Event replay, duplicate delivery and late-arriving events tested.
- [ ] Cosmos partition key, throughput and conflict strategy load-tested.
- [ ] Monitoring, alerting, RTO/RPO and recovery runbooks reviewed.
- [ ] Security and cost review approved.
