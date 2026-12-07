# Security and Data Governance

## Identity and access
- Prefer managed identities and workload identity federation over long-lived credentials.
- Apply least privilege at subscription, resource, storage, catalog, schema and table levels.
- Separate developer, deployment and runtime identities.
- Review privileged access periodically and audit permission changes.

## Secrets and configuration
- Store secrets in Azure Key Vault and reference them at runtime.
- Never commit credentials, connection strings, access tokens, certificates or private endpoints containing sensitive identifiers.
- Keep environment-specific configuration outside source code.
- Rotate credentials according to organisational policy.

## Data protection
- Classify data before ingestion.
- Minimise collection and retention of personal or sensitive fields.
- Apply masking, tokenisation or filtering based on approved policy.
- Encrypt data in transit and at rest using supported platform controls.
- Restrict raw and quarantine access.
- Use synthetic data in examples and tests.

## Unity Catalog
- Organise catalogs, schemas and tables around ownership and environment boundaries.
- Use groups and service principals rather than individual grants wherever practical.
- Govern external locations and storage credentials centrally.
- Enable lineage and audit capabilities appropriate to the workspace configuration.
- Review grants and ownership as part of deployment.

## Network controls
Validate private endpoints, DNS, firewall rules, routing and service-to-service connectivity as one end-to-end design. A private endpoint alone does not guarantee that the calling service resolves or routes to the intended private address.

## CI/CD controls
- Protect the main branch and require review for material changes.
- Run formatting, linting and tests before deployment.
- Use environment approvals and scoped deployment identities.
- Separate infrastructure provisioning from data workload release where appropriate.
- Scan dependencies and infrastructure definitions.
