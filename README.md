# Azure Retail Data Platform
### Enterprise reference architecture | Azure · Databricks · PySpark · ADF · Streaming · Data Governance

A portfolio-grade reference implementation demonstrating how to design a secure, scalable hybrid **batch and real-time retail data platform** on Microsoft Azure.

> **Portfolio disclaimer:** This is an independently developed reference design using synthetic data and illustrative code. It is not a representation of any employer's/client's production environment, and no confidential assets or credentials are included.

## Business problem
Retail platforms receive data from point-of-sale (POS), e-commerce, inventory, product, supplier and customer systems. They need to process scheduled enterprise feeds alongside low-latency events, maintain trusted analytical datasets, and serve operational applications without compromising governance or resilience.

This project demonstrates an architecture that:
- Ingests batch files and API extracts using Azure Data Factory (ADF).
- Processes data with Azure Databricks and PySpark using a Medallion architecture.
- Supports event-driven ingestion through Azure Event Hubs and Kafka-compatible producers.
- Uses Azure Functions for event/API integration patterns and Cosmos DB as an operational serving store.
- Applies data quality, access control, lineage, secrets management and CI/CD practices.
- Documents regional resilience, observability, and cost-aware design choices.

## Architecture at a glance

```mermaid
flowchart LR
  subgraph Sources["Retail source systems"]
    POS["POS / Store systems"]
    ECOM["E-commerce / APIs"]
    ERP["ERP / Inventory / Supplier"]
  end

  subgraph Ingestion["Ingestion"]
    ADF["Azure Data Factory"]
    EH["Azure Event Hubs"]
    K["Kafka producers"]
  end

  subgraph Lake["Lakehouse - ADLS Gen2"]
    B["Bronze - raw"]
    S["Silver - validated"]
    G["Gold - curated"]
  end

  subgraph Compute["Processing and analytics"]
    DBX["Azure Databricks / PySpark"]
    UC["Unity Catalog"]
    FAB["Microsoft Fabric / BI"]
  end

  subgraph Serving["Operational serving"]
    FN["Azure Functions / API integration"]
    COS["Azure Cosmos DB"]
  end

  POS --> ADF
  ECOM --> ADF
  ERP --> ADF
  POS --> EH
  ECOM --> K
  K --> EH
  ADF --> B
  EH --> B
  B --> DBX
  DBX --> S
  S --> G
  UC --- DBX
  G --> FAB
  G --> FN
  EH --> FN
  FN --> COS
```

The diagram is logical, not a deployment blueprint. Exact routing, throughput, partitioning, network topology and regional failover settings must be validated against workload requirements.

## Repository map

| Path | Purpose |
|---|---|
| `architecture/` | Context, component responsibilities and architecture decisions |
| `databricks/` | Parameterised Medallion notebooks, reusable transformations, logging and Delta Lake patterns |
| `data-quality/` | Reusable validation rules and expectations |
| `streaming/` | Event ingestion design and operational considerations |
| `serving/` | Cosmos DB serving model and integration contract |
| `governance/` | Security, access, lineage and data handling principles |
| `sample-data/` | Synthetic retail input data |
| `resources/` and `databricks.yml` | Databricks Asset Bundle job orchestration and environment targets |\n| `tests/` | Data-contract and optional local PySpark transformation tests |

## Technology map

- **Cloud:** Microsoft Azure, ADLS Gen2, Azure Data Factory
- **Lakehouse:** Azure Databricks, Apache Spark / PySpark, Delta Lake, Unity Catalog
- **Streaming:** Azure Event Hubs, Kafka-compatible producers, Structured Streaming concepts
- **Serving/integration:** Azure Functions, API Management patterns, Azure Cosmos DB
- **Analytics:** Microsoft Fabric / Power BI consumption patterns
- **Engineering:** Git, Azure DevOps CI/CD, infrastructure-as-code concepts, Python, SQL

## Data flow

1. **Land:** ADF batch pipelines and streaming consumers write source-aligned data into the Bronze layer with ingestion metadata.
2. **Standardise:** Databricks validates schemas, normalises timestamps and identifiers, handles duplicates, and quarantines invalid records into Silver.
3. **Curate:** Gold datasets provide business-ready facts and dimensions for sales, inventory and product analytics.
4. **Serve:** Curated changes or selected event streams can be published to operational services through controlled integration components.
5. **Govern:** Catalog permissions, least-privilege identities, secret references, lineage and quality results are applied throughout.

## Engineering principles
- Idempotent processing and replayable ingestion
- Schema contracts and explicit evolution policies
- Separation of raw, validated and business-curated data
- Least-privilege access and managed identities
- Observable pipelines with actionable failure signals
- Infrastructure and deployment configuration separated from application code
- Synthetic data only; no secrets committed to source control

## Run locally
The examples are intentionally small and can be adapted to a Databricks workspace. For local inspection, use Python 3.10+.

```bash
python -m pip install -r requirements.txt
python -m pytest -q
```

The PySpark notebook-style example is illustrative; a Spark runtime and Delta Lake-compatible environment are required to execute the full lakehouse workflow.

## Roadmap
- [x] Document hybrid batch/streaming architecture
- [x] Add synthetic retail data and transformation examples
- [x] Define quality, governance and serving patterns
- [x] Add Databricks Asset Bundle orchestration with retries, timeouts and parameters\n- [x] Document monitoring, alerting and recovery procedures\n- [ ] Add deployable Azure infrastructure modules
- [ ] Add end-to-end integration tests against an Azure test environment
- [ ] Add benchmark results from a documented, reproducible workload

## About
This repository is part of a Data Architect / Lead Data Engineer portfolio, highlighting enterprise data platform design, hands-on data engineering, architecture trade-offs, and delivery practices across batch and real-time workloads.

**Author:** Chandradeep Deshbhratar  
**Focus:** Azure Data Architecture · Databricks · PySpark · Enterprise Data Engineering

If you find this reference useful, feel free to open an issue with a question or improvement suggestion.

## Implementation modules

The repository now includes executable-style reference assets beyond the architecture overview:

| Capability | Implementation |
|---|---|
| Databricks Medallion | [Bronze ingestion](databricks/01_bronze_ingestion.py), [Silver validation/quarantine](databricks/02_silver_validation.py), [Gold aggregation](databricks/03_gold_sales_aggregation.py) |\n| Databricks orchestration | [Asset Bundle](databricks.yml), [Job definition](resources/retail_job.yml), [Monitoring and recovery runbook](docs/monitoring-and-recovery.md) |
| ADF batch ingestion | [Pipeline template](adf/pipelines/pl_retail_batch_ingestion.json), parameterised source and sink datasets |
| Real-time ingestion | [Event Hubs Kafka-compatible Structured Streaming consumer](streaming/event_hubs_to_delta.py) |
| Operational serving | [Azure Functions + Cosmos DB upsert](function-app/function_app.py) |
| CI/CD | [Azure DevOps validation pipeline](azure-pipelines.yml) |
| Architecture diagrams | [End-to-end platform](architecture/diagrams/end-to-end-platform.mmd), [streaming sequence](architecture/diagrams/streaming-sequence.mmd) |
| Deployment | [Deployment guide](docs/deployment-guide.md) |

## Quick validation

```bash
python -m pip install -r requirements.txt
python -m pytest -q
python -m compileall -q databricks function-app
```

The CI pipeline validates Python syntax, unit tests and ADF/Functions JSON files. It does not provision or deploy Azure resources.

For workspace and service setup, see the module READMEs and the [deployment guide](docs/deployment-guide.md). Review [production readiness limitations](docs/production-readiness.md) before adapting these examples to a real environment.
\n## Databricks operations\n\nThe Databricks Asset Bundle defines a sequential Bronze → Silver → Gold job with configurable parameters, task retries, timeouts, a Silver quality threshold and single-run concurrency control. Each notebook emits structured JSON events to driver logs. See the [deployment guide](docs/deployment-guide.md) and [monitoring/recovery runbook](docs/monitoring-and-recovery.md). The bundle is a reference configuration and still requires validation, identity setup, notification configuration and deployment in a real Databricks workspace.\n