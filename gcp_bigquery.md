## Google BigQuery Best Practices

## 1. Performance Optimization — Top 5 Practices

| #     | Best Practice                                       | Description                                                                                   | Example                                                                              |
| ----- | --------------------------------------------------- | --------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| **1** | **Partition tables by date/time columns**           | Avoid scanning unnecessary data by partitioning large tables.                                 | Partition sales table by `order_date` so queries only scan required days/months.     |
| **2** | **Use clustering for frequently filtered columns**  | Improves query performance by organizing similar data together within partitions.             | Cluster customer transactions by `customer_id`, `region`.                            |
| **3** | **Avoid `SELECT *` and scan only required columns** | BigQuery is columnar; selecting unnecessary columns increases scan size and latency.          | Prefer `SELECT customer_id, revenue` instead of `SELECT *`.                          |
| **4** | **Use optimized SQL patterns**                      | Avoid expensive operations like unnecessary joins, cross joins, and repeated transformations. | Pre-aggregate data in Gold tables instead of recalculating complex joins repeatedly. |
| **5** | **Use materialized views and query caching**        | Reuse precomputed results for frequently executed queries.                                    | Dashboard queries against daily sales aggregates can use materialized views.         |

### Additional Enterprise Practices

* Use **BigQuery BI Engine** for low-latency dashboards.
* Use **nested and repeated fields** to avoid expensive joins.
* Analyze query execution plans using **Query Explain**.
* Use **slot reservations** for predictable performance workloads.

---

# 2. Cost Optimization — Top 5 Practices

| #     | Best Practice                                                   | Description                                       | Example                                                                       |
| ----- | --------------------------------------------------------------- | ------------------------------------------------- | ----------------------------------------------------------------------------- |
| **1** | **Control data scanned by queries**                             | Query cost is mainly based on bytes processed.    | Partition pruning reduces a 10 TB scan to 100 GB.                             |
| **2** | **Implement table partition expiration and lifecycle policies** | Automatically remove unnecessary historical data. | Delete temporary staging tables after 30 days.                                |
| **3** | **Use appropriate storage layers**                              | Separate frequently accessed and historical data. | Bronze/Silver/Gold architecture with cold historical data in cheaper storage. |
| **4** | **Use scheduled queries efficiently**                           | Avoid running expensive jobs unnecessarily.       | Run daily aggregation instead of refreshing every hour when not needed.       |
| **5** | **Monitor and govern BigQuery usage**                           | Track expensive queries and users.                | Use INFORMATION_SCHEMA.JOBS to identify high-cost SQL.                        |

### Additional Enterprise Practices

* Use **BigQuery Editions / reservations** instead of uncontrolled on-demand usage.
* Apply **quotas and workload management**.
* Use **dry runs** before executing large queries.
* Avoid duplicate copies of large datasets.
* Compress and optimize external data formats (Parquet > CSV).

---

# 3. Security & Governance — Top 5 Practices

| #     | Best Practice                                  | Description                                         | Example                                                             |
| ----- | ---------------------------------------------- | --------------------------------------------------- | ------------------------------------------------------------------- |
| **1** | **Implement least privilege IAM access**       | Users should only receive required permissions.     | Analysts get dataset-level read access, engineers get write access. |
| **2** | **Use row-level security policies**            | Restrict rows based on user identity or attributes. | Managers see only their team's employee records.                    |
| **3** | **Use column-level security with policy tags** | Protect sensitive columns.                          | Hide `salary`, `SSN`, `credit_card_number` from unauthorized users. |
| **4** | **Enable auditing and monitoring**             | Track who accessed what data.                       | Use Cloud Audit Logs for compliance investigations.                 |
| **5** | **Encrypt and manage keys securely**           | Protect data at rest and in transit.                | Use Customer Managed Encryption Keys (CMEK) through Cloud KMS.      |

### Additional Enterprise Security Practices

* Use **authorized views** for controlled data sharing.
* Separate environments:

  ```
  dev-project
  test-project
  prod-project
  ```
* Use service accounts instead of personal credentials.
* Store secrets in **Google Secret Manager**.
* Implement **VPC Service Controls** for preventing data exfiltration.
* Apply **Data Catalog / Dataplex governance**.

---

# Enterprise BigQuery Reference Architecture

```
                Users / Applications
                         |
                         |
                 IAM + RBAC Controls
                         |
        ----------------------------------
        |                                |
  BigQuery Datasets              Authorized Views
        |
 -------------------------------
 |             |                |
Bronze       Silver            Gold
Raw          Cleansed          Business
Data         Data              Aggregates
 |
 |
Partition + Clustered Tables
 |
 |
Row Security + Column Security
 |
 |
Audit Logs + Monitoring
```

---

## Recommended Production Checklist

### Performance

✅ Partition large tables
✅ Cluster high-cardinality columns
✅ Avoid SELECT *
✅ Optimize joins
✅ Use materialized views

### Cost

✅ Monitor bytes scanned
✅ Use partition pruning
✅ Remove unused tables
✅ Use reservations/workload management
✅ Optimize scheduled jobs

### Security

✅ IAM least privilege
✅ Row-level security
✅ Column-level security
✅ Audit logging
✅ CMEK + Secret Manager

For a **large enterprise BigQuery platform (banking, telecom, retail)**, these practices are typically combined with **Dataplex governance, Data Catalog, IAM Conditions, policy tags, and centralized data access policies**.

**1. Data Modeling Best Practices**

| #     | Practice                                     | Description                                                 | Example                                              |
| ----- | -------------------------------------------- | ----------------------------------------------------------- | ---------------------------------------------------- |
| **1** | Use a layered data architecture (Medallion)  | Separate raw, cleansed, and business-ready data.            | Bronze → Silver → Gold datasets.                     |
| **2** | Design tables around business domains        | Organize data by ownership and usage.                       | `customer_domain`, `sales_domain`, `finance_domain`. |
| **3** | Avoid excessive normalization                | BigQuery performs well with denormalized analytical models. | Star schema with fact and dimension tables.          |
| **4** | Use nested and repeated fields appropriately | Reduce joins for hierarchical data.                         | Customer → Orders → Order Items.                     |
| **5** | Maintain consistent naming standards         | Improves discoverability and governance.                    | `fact_sales`, `dim_customer`, `vw_customer_secure`.  |

**2. Data Ingestion Best Practices**
| #     | Practice                             | Description                                         | Example                                           |
| ----- | ------------------------------------ | --------------------------------------------------- | ------------------------------------------------- |
| **1** | Use batch vs streaming appropriately | Avoid streaming costs when latency is not required. | Daily files → Batch load; IoT events → Streaming. |
| **2** | Load data in efficient formats       | Columnar formats reduce storage and query cost.     | Parquet > CSV.                                    |
| **3** | Implement incremental loading        | Avoid full reloads.                                 | Load only yesterday's transactions.               |
| **4** | Maintain ingestion metadata          | Track pipeline status and lineage.                  | `pipeline_audit` table.                           |
| **5** | Validate data before loading         | Prevent bad data entering analytics layers.         | Schema checks, null checks, duplicate checks.     |

**3. Data Pipeline Development Best Practices**
| #     | Practice                             | Description                            |
| ----- | ------------------------------------ | -------------------------------------- |
| **1** | Use Infrastructure as Code (IaC)     | Automate BigQuery resources.           |
| **2** | Use CI/CD for SQL deployments        | Treat SQL as production code.          |
| **3** | Parameterize environments            | Separate dev/test/prod configurations. |
| **4** | Implement automated testing          | Validate SQL and data quality.         |
| **5** | Version-control all SQL and metadata | Use Git-based workflows.               |


**bigquery Best Practices**

| Area        | Most Important Practices                       |
| ----------- | ---------------------------------------------- |
| Performance | Partitioning, clustering, optimized SQL        |
| Cost        | Reduce scans, reservations, lifecycle policies |
| Security    | IAM, RLS, policy tags, auditing                |
| Modeling    | Star schema, medallion architecture            |
| Pipelines   | Incremental loads, metadata tracking           |
| Quality     | Automated tests and validation                 |
| DevOps      | Git + CI/CD + IaC                              |
| Operations  | Monitoring and alerting                        |
| Reliability | Snapshots and recovery                         |
| Sharing     | Authorized views and data products             |

# dbt Best Practices for BigQuery (Enterprise Production Guide)

dbt (data build tool) is commonly used with BigQuery to implement **analytics engineering**, where SQL transformations are version-controlled, tested, documented, and deployed through CI/CD.

A mature enterprise dbt + BigQuery implementation follows these practices.

---

# 1. Project Structure Best Practices

## Use a modular project structure

Recommended layout:

```
dbt_project/
│
├── models/
│   │
│   ├── staging/
│   │     ├── stg_customer.sql
│   │     └── stg_orders.sql
│   │
│   ├── intermediate/
│   │     └── int_customer_orders.sql
│   │
│   └── marts/
│         ├── finance/
│         │     └── fct_sales.sql
│         └── customer/
│               └── dim_customer.sql
│
├── tests/
│
├── macros/
│
├── snapshots/
│
├── seeds/
│
├── analyses/
│
├── packages.yml
│
├── dbt_project.yml
│
└── README.md
```

Recommended layers:

```
Source Systems
      |
      |
Bronze (Raw BigQuery tables)
      |
      |
dbt staging models
      |
      |
Intermediate models
      |
      |
Business marts
      |
      |
BI / ML / Reporting
```

---

# 2. Model Design Best Practices

## Use staging models for source cleanup

Avoid directly querying raw tables everywhere.

Bad:

```sql
SELECT *
FROM raw.customer_table
```

Better:

```sql
-- models/staging/stg_customer.sql

SELECT
    customer_id,
    LOWER(email) AS email,
    created_date
FROM {{ source('crm','customer') }}
```

Benefits:

* Centralized cleaning logic
* Easier testing
* Better lineage

---

# 3. Use Sources Instead of Hardcoding Tables

Define sources:

`models/sources.yml`

```yaml
sources:
  - name: crm
    database: prod-project
    schema: raw
    tables:
      - name: customer
      - name: orders
```

Use:

```sql
SELECT *
FROM {{ source('crm','customer') }}
```

Benefits:

✅ Lineage tracking
✅ Documentation
✅ Freshness monitoring

---

# 4. Use Incremental Models for Large Tables

Avoid rebuilding billions of rows.

Example:

```sql
{{ config(
    materialized='incremental',
    unique_key='order_id'
) }}

SELECT *
FROM {{ source('sales','orders') }}

{% if is_incremental() %}

WHERE order_timestamp >
(
 SELECT MAX(order_timestamp)
 FROM {{ this }}
)

{% endif %}
```

BigQuery benefits:

* Lower cost
* Faster execution
* Reduced slot usage

---

# 5. Configure BigQuery Partitioning and Clustering

For large fact tables:

```sql
{{ config(
    materialized='table',
    partition_by={
      "field": "order_date",
      "data_type": "date"
    },
    cluster_by=[
      "customer_id",
      "region"
    ]
) }}

SELECT *
FROM {{ ref('stg_orders') }}
```

Creates:

```
BigQuery Table

Partition:
order_date

Cluster:
customer_id
region
```

Benefits:

* Faster queries
* Lower BigQuery scan cost

---

# 6. Use ref() Instead of Table Names

Avoid:

```sql
SELECT *
FROM analytics.customer_orders
```

Use:

```sql
SELECT *
FROM {{ ref('customer_orders') }}
```

Benefits:

* Automatic dependency graph
* Lineage
* Correct deployment ordering

Example:

```
stg_customer
       |
       |
int_customer_orders
       |
       |
dim_customer
```

---

# 7. Apply Testing Everywhere

Every important model should have tests.

Example:

`schema.yml`

```yaml
models:

- name: dim_customer

  columns:

  - name: customer_id
    tests:
      - unique
      - not_null

  - name: email
    tests:
      - not_null
```

Common tests:

| Test            | Purpose               |
| --------------- | --------------------- |
| unique          | Duplicate detection   |
| not_null        | Missing values        |
| relationships   | Referential integrity |
| accepted_values | Domain validation     |

Example:

```yaml
status:
 tests:
   - accepted_values:
       values:
         - ACTIVE
         - CLOSED
```

---

# 8. Use dbt Documentation and Metadata

Document every business model.

Example:

```yaml
models:

- name: fct_sales

  description:
    "Daily sales transaction fact table"

  columns:

  - name: revenue
    description:
      "Total transaction revenue"
```

Generate:

```
dbt docs generate
dbt docs serve
```

Creates:

* Data dictionary
* Lineage graph
* Model ownership

---

# 9. Use Macros for Reusable Logic

Avoid repeating SQL.

Bad:

```sql
WHERE deleted_flag='N'
```

Everywhere.

Create:

```sql
{% macro active_records(column) %}

{{column}} = 'N'

{% endmacro %}
```

Use:

```sql
WHERE {{ active_records('deleted_flag') }}
```

Benefits:

* DRY SQL
* Standardization

---

# 10. Use Packages for Enterprise Features

`packages.yml`

Example:

```yaml
packages:

- package: dbt-labs/dbt_utils
  version: 1.1.1
```

Useful packages:

| Package          | Purpose           |
| ---------------- | ----------------- |
| dbt_utils        | Generic utilities |
| dbt_expectations | Data quality      |
| codegen          | Generate SQL      |

---

# 11. Separate Environments

Recommended:

```
GCP Organization

├── dev-project
│
├── qa-project
│
└── prod-project
```

dbt profiles:

```
dev:
 dataset:
   analytics_dev

prod:
 dataset:
   analytics_prod
```

Never develop directly in production.

---

# 12. Use CI/CD for dbt Deployment

Enterprise workflow:

```
Developer

   |
   |
Git Pull Request

   |
   |
CI Pipeline

   |
   |
dbt test

   |
   |
Merge

   |
   |
Production Deployment

   |
   |
dbt build
```

Pipeline commands:

```bash
dbt deps

dbt compile

dbt test

dbt build
```

---

# 13. Use dbt Build Instead of Separate Commands

Instead of:

```bash
dbt run
dbt test
```

Prefer:

```bash
dbt build
```

It executes:

```
Models
Seeds
Snapshots
Tests
```

with dependency awareness.

---

# 14. Use Snapshots for Slowly Changing Dimensions

Example:

Customer address history:

```
Customer
---------
ID  Name   Address
1   Bob    Sydney

After change:

1   Bob    Melbourne
```

dbt snapshot keeps history:

```
ID Name Address     Valid_from
1  Bob  Sydney      2025-01-01
1  Bob  Melbourne   2026-01-01
```

---

# 15. Implement Data Freshness Checks

Example:

```yaml
sources:

- name: sales

  freshness:
    warn_after:
      count: 6
      period: hour

    error_after:
      count: 12
      period: hour
```

Detects:

* Broken pipelines
* Delayed ingestion

---

# 16. Optimize BigQuery Cost Through dbt

## Use:

✅ Incremental models
✅ Partitioned tables
✅ Clustering
✅ Materialized views
✅ Appropriate materialization

Avoid:

❌ Rebuilding large tables daily
❌ SELECT * in production models
❌ Excessive intermediate tables

---

# 17. Use Appropriate Materializations

| Type        | Use Case                     |
| ----------- | ---------------------------- |
| view        | Small/light transformations  |
| table       | Large reusable datasets      |
| incremental | Very large changing datasets |
| ephemeral   | Temporary reusable SQL       |

Example:

```sql
{{ config(
 materialized='incremental'
) }}
```

---

# 18. Implement Naming Standards

Example:

```
stg_<source>_<entity>

stg_sales_orders.sql


int_<business_process>

int_customer_orders.sql


dim_<entity>

dim_customer.sql


fct_<transaction>

fct_sales.sql
```

---

# 19. Use Ownership and Governance Metadata

Example:

```yaml
meta:
  owner: data-platform-team
  pii: true
  domain: customer
```

Useful for:

* Governance
* Auditing
* Data catalog integration

---

# 20. Production Monitoring

Monitor:

* dbt job failures
* execution duration
* model freshness
* BigQuery slot usage
* query cost

Integrations:

* Cloud Composer / Airflow
* Cloud Build
* GitHub Actions
* Cloud Monitoring

---

# Enterprise Reference Architecture

```
              Git Repository
                    |
                    |
              CI/CD Pipeline
                    |
                    |
              dbt Runtime Container
                    |
        -----------------------------
        |             |             |
     dbt models    dbt tests    docs
        |
        |
       BigQuery
        |
 -----------------------------
 |            |              |
staging   intermediate     marts

        |
        |
 BI / ML / Applications

Governance:
Dataplex + IAM + Policy Tags

Security:
RLS + Column Security + Audit Logs
```

---

## Top 10 Must-Have dbt + BigQuery Practices

| Priority | Practice                              |
| -------- | ------------------------------------- |
| ⭐⭐⭐⭐⭐    | Use `ref()` and `source()` everywhere |
| ⭐⭐⭐⭐⭐    | Incremental models for large tables   |
| ⭐⭐⭐⭐⭐    | Partition and cluster BigQuery tables |
| ⭐⭐⭐⭐⭐    | Automated testing                     |
| ⭐⭐⭐⭐⭐    | CI/CD deployment                      |
| ⭐⭐⭐⭐     | Layered model design                  |
| ⭐⭐⭐⭐     | Documentation and lineage             |
| ⭐⭐⭐⭐     | Environment separation                |
| ⭐⭐⭐⭐     | Reusable macros                       |
| ⭐⭐⭐⭐     | Data freshness monitoring             |

For a **large enterprise BigQuery platform**, the common production stack is:

**dbt Core + Git + CI/CD + Airflow/Cloud Composer or Argo + BigQuery + Dataplex + IAM/Policy Tags + Data Quality Framework**.


# Top 10 Best Practices for Running dbt Jobs on Argo Workflows (Production Guide)

Running dbt on Argo Workflows is a common Kubernetes-native pattern for enterprise data platforms because it provides **containerized execution, scheduling, retries, dependency management, scalability, and GitOps-based deployment**.

A typical architecture:

```text
                 Git Repository
                       |
                       |
                 CI/CD Pipeline
                       |
                       |
              dbt Container Image
                       |
                       |
              Argo Workflow Engine
                       |
        --------------------------------
        |              |               |
     dbt Job       dbt Test        dbt Docs
        |
        |
     BigQuery
        |
  ----------------
  |              |
Raw Data     Analytics Models
```

---

# 1. Package dbt as an Immutable Container Image

## Best Practice

Do not install dbt dynamically during workflow execution.

Build a versioned container:

```dockerfile
FROM python:3.11-slim

RUN pip install \
    dbt-bigquery==1.9.0

COPY entrypoint.sh /app/

WORKDIR /app

ENTRYPOINT ["./entrypoint.sh"]
```

Image:

```bash
dbt-runtime:1.0.0
```

Benefits:

✅ Consistent runtime
✅ Faster execution
✅ Reproducibility
✅ Easier rollback

---

# 2. Keep dbt Project Separate from Runtime Image

Avoid rebuilding container for every SQL change.

Recommended:

```
dbt-runtime-container
        |
        |
        +-- dbt-core
        +-- dbt-bigquery
        +-- python dependencies


dbt-project-repository
        |
        |
        +-- models
        +-- macros
        +-- tests
        +-- dbt_project.yml
```

Workflow:

```
Argo starts container
          |
          |
Clone dbt project from Git
          |
          |
Execute dbt build
```

Benefits:

* Reusable runtime
* Independent releases
* Faster deployments

---

# 3. Use Kubernetes Secrets for Credentials

Never store:

❌ Service account JSON in Git
❌ Credentials in workflow YAML
❌ Credentials as command arguments

Bad:

```yaml
args:
 - --credentials=/secret/key.json
```

Better:

```
Google Secret Manager
          |
          |
External Secrets Operator
          |
          |
Kubernetes Secret
          |
          |
dbt Pod
```

Example:

```yaml
env:
- name: GOOGLE_APPLICATION_CREDENTIALS
  value: /secrets/gcp/key.json
```

---

# 4. Use Workload Identity Instead of Service Account Keys

For GKE production environments:

Preferred:

```
Argo Pod
    |
    |
Kubernetes Service Account
    |
    |
GCP Workload Identity
    |
    |
Google Service Account
    |
    |
BigQuery
```

Benefits:

✅ No credential files
✅ Automatic rotation
✅ Better security posture

---

# 5. Use Argo Parameters for Dynamic dbt Execution

Avoid hardcoding:

```yaml
command:
- dbt
- build
```

Use parameters:

```yaml
arguments:
 parameters:

 - name: command
   value: build

 - name: target
   value: prod

 - name: project
   value: customer-analytics
```

Workflow execution:

```bash
argo submit dbt-workflow.yaml \
-p project=customer \
-p command=build
```

---

# 6. Use dbt Build as the Standard Command

Prefer:

```bash
dbt build
```

instead of:

```bash
dbt run
dbt test
```

`dbt build` executes:

```
Models
 |
Tests
 |
Snapshots
 |
Seeds
```

with dependency ordering.

Example:

```yaml
container:
 command:
 - dbt

 args:
 - build
```

---

# 7. Implement Workflow Dependency Management

For enterprise pipelines:

Example:

```
                 Ingestion
                    |
                    |
              Raw Validation
                    |
                    |
                 dbt Build
                    |
          -------------------
          |                 |
      Data Quality       Publish
```

Argo DAG:

```yaml
dag:

tasks:

- name: ingestion
  template: ingestion-job


- name: dbt-build
  dependencies:
  - ingestion
  template: dbt-job


- name: quality-check
  dependencies:
  - dbt-build
  template: quality-job
```

Benefits:

✅ Correct execution order
✅ Parallel execution
✅ Failure isolation

---

# 8. Configure Retry and Failure Handling

Production jobs fail because of:

* Temporary BigQuery errors
* Network failures
* API throttling

Example:

```yaml
retryStrategy:

 limit: 3

 retryPolicy:
   OnTransientError
```

Add:

```
Retry
 |
Wait
 |
Retry
 |
Failure notification
```

---

# 9. Add Observability and Audit Logging

Every dbt execution should capture:

```
workflow_id
dbt_project
run_id
start_time
end_time
status
models_processed
rows_processed
error_message
```

Example audit table:

```
platform_metadata.dbt_run_history
```

Integrations:

* Argo UI
* Cloud Logging
* BigQuery audit tables
* Prometheus/Grafana

---

# 10. Implement CI/CD and GitOps Deployment

Recommended workflow:

```
Developer
    |
    |
Git Pull Request
    |
    |
CI Pipeline

 - dbt compile
 - dbt test
 - SQL validation

    |
    |
Container Build

    |
    |
Deploy Argo Workflow

    |
    |
Production Execution
```

Example:

```
GitHub
 |
 |
ArgoCD
 |
 |
Kubernetes
 |
 |
Argo Workflow
 |
 |
dbt Container
 |
 |
BigQuery
```

---

# Additional Enterprise Best Practices

## Use Resource Limits

Prevent one dbt job consuming the cluster:

```yaml
resources:

 requests:
   cpu: "2"
   memory: "4Gi"

 limits:
   cpu: "4"
   memory: "8Gi"
```

---

## Use Separate Namespaces

Example:

```
Kubernetes Cluster

├── data-dev
│    └── dbt jobs
│
├── data-test
│    └── dbt jobs
│
└── data-prod
     └── dbt jobs
```

---

## Use dbt Artifacts

Store:

```
target/
 |
 ├── manifest.json
 ├── run_results.json
 └── catalog.json
```

Upload to:

* GCS
* BigQuery metadata tables
* Data Catalog

Useful for:

* Lineage
* Monitoring
* Impact analysis

---

# Recommended Production Architecture

```
                    Git Repository
                          |
                          |
                    CI/CD Pipeline
                          |
                          |
                  dbt Runtime Image
                          |
                          |
                    Argo Workflow
                          |
        --------------------------------
        |              |               |
    dbt build      dbt test       dbt docs
        |
        |
       BigQuery
        |
 --------------------------------
 |              |               |
Bronze       Silver           Gold

Security:
--------------------------------
Workload Identity
Secrets Manager
IAM
Policy Tags

Operations:
--------------------------------
Argo UI
Cloud Logging
Monitoring
Audit Tables
```

---

# Top 10 Summary

| Priority | Practice                                 |
| -------- | ---------------------------------------- |
| ⭐⭐⭐⭐⭐    | Containerize dbt runtime                 |
| ⭐⭐⭐⭐⭐    | Separate runtime image from dbt projects |
| ⭐⭐⭐⭐⭐    | Use Workload Identity / Secrets Manager  |
| ⭐⭐⭐⭐⭐    | Parameterize workflows                   |
| ⭐⭐⭐⭐⭐    | Use `dbt build`                          |
| ⭐⭐⭐⭐⭐    | Use Argo DAG dependencies                |
| ⭐⭐⭐⭐     | Configure retries                        |
| ⭐⭐⭐⭐     | Add monitoring and audit tables          |
| ⭐⭐⭐⭐     | Use CI/CD + GitOps                       |
| ⭐⭐⭐⭐     | Store dbt artifacts                      |

For a **large enterprise GCP data platform**, the common production combination is:

**Argo Workflows + Kubernetes + dbt Container Runtime + BigQuery + GitOps (ArgoCD) + Workload Identity + Secret Manager + Dataplex Governance**.

