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
1. Create the Unity Catalog catalog/schemas and landing Volume required by the selected target.
2. Confirm the Runtime version and worker node type configured in `databricks.yml` are available in the workspace/region.
3. Install the Databricks CLI and authenticate using an approved deployment identity.
4. Validate and deploy the Asset Bundle:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run retail_orders_pipeline -t dev
```

5. Configure the production catalog, landing path, compute and runtime variables before deploying with `-t prod`. Use a separate least-privilege runtime identity for the job; do not use a personal token or commit credentials.
6. Configure job failure notifications and duration warnings in the Databricks workspace UI.

The job runs Bronze, Silver and Gold sequentially, retries failed tasks twice, and limits concurrency to one run because Gold currently uses a full refresh. Silver fails when its rejected-row ratio exceeds the configured threshold. See [Databricks monitoring and recovery](monitoring-and-recovery.md).

## 4. Event Hubs
Create a test namespace and entity, configure supported Kafka endpoint/authentication settings, then provide secure runtime configuration to the streaming job. Verify checkpoint persistence, replay behaviour and consumer lag.

## 5. Azure Functions and Cosmos DB
Create a Function App and Cosmos DB container with partition key `/storeId`. Enable managed identity and grant data-plane write permission. Configure app settings in the Function App configuration; do not commit secrets or local settings.

## 6. CI/CD
The root `azure-pipelines.yml` validates Python syntax, unit tests and JSON templates. It does not deploy cloud resources or deploy the Databricks Asset Bundle. Add environment-specific deployment stages only after defining service connections, approvals, variable groups/Key Vault integration, CLI installation and IaC state strategy.

## 7. Release checklist
- [ ] Resource names, regions, SKUs and network topology reviewed.
- [ ] Managed identities and least-privilege permissions tested.
- [ ] Secrets stored in Key Vault or secure pipeline variables.
- [ ] ADF linked services and dataset references validated.
- [ ] Databricks bundle validated against the target workspace.
- [ ] Databricks job identity, Unity Catalog grants and Volume access validated.
- [ ] Failure notifications, log retention and monitoring queries configured.
- [ ] Event replay, duplicate delivery and late-arriving events tested.
- [ ] Cosmos partition key, throughput and conflict strategy load-tested.
- [ ] Monitoring, alerting, RTO/RPO and recovery runbooks reviewed.
- [ ] Security and cost review approved.
