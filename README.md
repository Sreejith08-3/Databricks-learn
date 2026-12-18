# Databricks Learning & Practice

Hands-on notes, notebooks, reference sheets, and step-by-step screenshots covering Azure Databricks setup, PySpark fundamentals, Unity Catalog, and connecting Azure Data Lake Storage (ADLS Gen2) to Databricks.

## Repository Structure

```text
.
├── 01-workspace-setup/
│   ├── 01-azure-databricks-marketplace.png
│   ├── 02-create-databricks-workspace.png
│   ├── 03-workspace-deployment-complete.png
│   ├── 04-databricks-workspace-home.png
│   └── 05-create-workspace-folder.png
├── 02-pyspark/
│   ├── 01-pyspark-basics-to-intermediate.ipynb
│   ├── 02-pyspark-practice-exercises.ipynb
│   └── pyspark-reference-cheatsheet.md
├── 03-unity-catalog/
│   └── 01-unity-catalog-basics.ipynb
├── 04-adls-connections/
│   ├── adls-connection-methods.ipynb
│   ├── 01-access-key/
│   │   ├── 01-invalid-access-key-error.png
│   │   └── 02-access-key-read-csv-success.png
│   ├── 02-service-principal/
│   │   ├── 01-register-entra-app.png
│   │   ├── 02-app-registration-ids.png
│   │   ├── 03-create-client-secret.png
│   │   ├── 04-client-secret-created.png
│   │   ├── 05-assign-storage-blob-role.png
│   │   ├── 06-storage-iam-role-assignments.png
│   │   ├── 07-oauth-spark-conf-setup.png
│   │   ├── 08-oauth-read-csv-from-adls.png
│   │   └── 09-display-customer-dataframe.png
│   ├── 03-key-vault-secret-scope/
│   │   ├── 01-create-key-vault-review.png
│   │   ├── 02-assign-key-vault-secrets-officer.png
│   │   ├── 03-key-vault-networking-config.png
│   │   ├── 04-create-key-vault-secret.png
│   │   ├── 05-key-vault-properties-uri-id.png
│   │   ├── 06-create-databricks-secret-scope.png
│   │   ├── 07-secret-scope-adls-read-code.png
│   │   └── 08-secret-scope-dbutils-ls-output.png
│   └── 04-access-connector-unity-catalog/
│       ├── 01-azure-access-connector-marketplace.png
│       ├── 02-assign-managed-identity-blob-role.png
│       ├── 03-unity-catalog-overview.png
│       ├── 04-create-schema-with-external-location.png
│       ├── 05-schema-created-in-catalog.png
│       ├── 06-sql-create-table-and-insert.png
│       ├── 07-sql-select-table-results.png
│       ├── 08-storage-credential-created.png
│       └── 09-serverless-read-adls-success.png
└── docs/
    └── databricks-day1-setup-guide.pdf
```

## Topics Covered

### 1. Workspace Setup (`01-workspace-setup/`)
Provisioning an Azure Databricks workspace in the Azure Portal and creating an initial workspace folder.

### 2. PySpark (`02-pyspark/`)
- **[01-pyspark-basics-to-intermediate.ipynb](02-pyspark/01-pyspark-basics-to-intermediate.ipynb)**: SparkSession, explicit schemas, transformations & actions, expressions, null handling, aggregations, joins, window functions, UDFs, Spark SQL, file formats (CSV, JSON, Parquet, Delta), partitioning, and caching.
- **[02-pyspark-practice-exercises.ipynb](02-pyspark/02-pyspark-practice-exercises.ipynb)**: Hands-on solutions for window ranking, null imputation, tenure bucketing, Spark SQL joins, and partitioned Delta tables.
- **[pyspark-reference-cheatsheet.md](02-pyspark/pyspark-reference-cheatsheet.md)**: Quick reference covering PySpark DataFrames, Delta Lake, Structured Streaming, optimization, and Spark SQL specifics.

### 3. Unity Catalog (`03-unity-catalog/`)
- **[01-unity-catalog-basics.ipynb](03-unity-catalog/01-unity-catalog-basics.ipynb)**: Creating and managing catalogs, schemas, tables, external locations, managed locations, and storage credentials.

### 4. Connecting ADLS Gen2 to Databricks (`04-adls-connections/`)
- **[adls-connection-methods.ipynb](04-adls-connections/adls-connection-methods.ipynb)**: Side-by-side notebook covering:
  1. **Direct Access Key** (`01-access-key/`) — quick practice using `spark.conf`
  2. **Service Principal (OAuth 2.0)** (`02-service-principal/`) — Entra ID app registration + `Storage Blob Data Contributor` RBAC
  3. **Azure Key Vault + Secret Scope** (`03-key-vault-secret-scope/`) — storing credentials in Key Vault and reading via `dbutils.secrets.get`
  4. **Access Connector + Unity Catalog** (`04-access-connector-unity-catalog/`) — managed identity + external locations (serverless-compatible, recommended for production)

### 5. Reference Docs (`docs/`)
- **[databricks-day1-setup-guide.pdf](docs/databricks-day1-setup-guide.pdf)**: Step-by-step setup slides covering ADLS Access Key and Azure Key Vault integration.

> **Note:** Exposed access keys, client secrets, and workspace/subscription identifiers in screenshots and notebook outputs have been redacted before publishing.
