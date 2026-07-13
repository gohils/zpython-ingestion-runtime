# Developer Guide: Generic ETL Runtime Container — Build Locally, Deploy to Argo on GCP

## Overview

This guide walks through building a **single, reusable Python ETL container** that simulates a configuration-driven framework. Instead of writing a new script per pipeline, the container reads a `config.json` file at runtime that declares which steps to run (extract → transform → load), while runtime parameters (source URL, project, dataset, table) are injected by Argo.

The demo pattern:

```
CSV file  →  Transform (rename columns, add audit columns)  →  BigQuery Raw Table
```

The core principle: **the container image never changes.** Only `config.json` and the runtime parameters change between pipelines.

---

## 1. Architecture

```
                    Git Repository
                           │
                   config/*.json
                           │
                           ▼
                 ┌────────────────────┐
                 │ Generic ETL Image  │
                 │   python main.py   │
                 └─────────┬──────────┘
                           │
                  Runtime Parameters
                           │
              ┌────────────┴─────────────┐
              │                           │
        Local Docker                Argo Workflow
              │                           │
              ▼                           ▼
        Download CSV                Download CSV
              │                           │
              ▼                           ▼
          Transform                  Transform
              │                           │
              ▼                           ▼
               BigQuery Raw Table
```

The `config.json` describes *what* to run (a list of registered task classes and their parameters). The Python runtime is a small **plugin registry + executor** — it never hardcodes pipeline-specific logic.

---

## 2. Project Structure

```
generic-etl-runtime/
├── Dockerfile
├── requirements.txt
├── main.py
├── config/
│   └── customer_ingestion.json
└── README.md
```

---

## 3. Prerequisites

- Python 3.12+
- Docker
- `gcloud` CLI authenticated to a GCP project
- `bq` CLI (ships with `gcloud`)
- A GCP project with the BigQuery API enabled

---

## 4. Create the BigQuery Dataset

```bash
bq mk --dataset my-project:raw_zone
bq ls
```

---

## 5. Define the Pipeline Config

`config/customer_ingestion.json` declares the pipeline as data, not code:

```json
{
    "pipeline_name": "customer_raw_ingestion",
    "extract": {
        "class_name": "CsvExtractor"
    },
    "transformations": [
        {
            "class_name": "RenameColumns",
            "parameters": {
                "mapping": {
                    "first_name": "customer_name"
                }
            }
        },
        {
            "class_name": "AddAuditColumns",
            "parameters": {
                "source_system": "github_demo"
            }
        }
    ],
    "load": {
        "class_name": "BigQueryLoader",
        "parameters": {
            "write_disposition": "WRITE_TRUNCATE"
        }
    }
}
```

Each `class_name` maps to a Python class registered in `main.py`. Adding a new pipeline later means adding a new JSON file — not touching the container.

---

## 6. Build the Single-Script Runtime

`main.py` implements four pieces:

1. **`PipelineContext`** — carries the dataframe, runtime parameters, and metadata between steps.
2. **`EtlBase`** — abstract base class every task implements (`execute(context)`).
3. **Task classes** — `CsvExtractor`, `RenameColumns`, `AddAuditColumns`, `BigQueryLoader`.
4. **`TASK_REGISTRY`** — a dict mapping config `class_name` strings to their Python class, plus a `PipelineExecutor` that reads `config.json` and runs the declared steps in order.

```python
import argparse
import json
import logging

import pandas as pd
from google.cloud import bigquery


# ---------------------------------------------------------
# CONTEXT
# ---------------------------------------------------------
class PipelineContext:
    def __init__(self):
        self.dataframe = None
        self.runtime_parameters = {}
        self.metadata = {}


# ---------------------------------------------------------
# BASE CLASS
# ---------------------------------------------------------
class EtlBase:
    def __init__(self, parameters=None):
        self.parameters = parameters or {}

    def execute(self, context):
        raise NotImplementedError


# ---------------------------------------------------------
# EXTRACT
# ---------------------------------------------------------
class CsvExtractor(EtlBase):
    def execute(self, context):
        url = context.runtime_parameters["input_url"]
        logging.info(f"Downloading file: {url}")
        df = pd.read_csv(url)
        context.dataframe = df
        context.metadata["record_count"] = len(df)
        return context


# ---------------------------------------------------------
# TRANSFORM
# ---------------------------------------------------------
class RenameColumns(EtlBase):
    def execute(self, context):
        mapping = self.parameters["mapping"]
        context.dataframe = context.dataframe.rename(columns=mapping)
        return context


class AddAuditColumns(EtlBase):
    def execute(self, context):
        source = self.parameters["source_system"]
        context.dataframe["ingestion_timestamp"] = pd.Timestamp.utcnow()
        context.dataframe["source_system"] = source
        return context


# ---------------------------------------------------------
# LOAD
# ---------------------------------------------------------
class BigQueryLoader(EtlBase):
    def execute(self, context):
        client = bigquery.Client()
        project = context.runtime_parameters["project"]
        dataset = context.runtime_parameters["dataset"]
        table = context.runtime_parameters["table"]
        table_id = f"{project}.{dataset}.{table}"

        job_config = bigquery.LoadJobConfig(
            write_disposition=self.parameters.get("write_disposition", "WRITE_APPEND")
        )

        logging.info(f"Loading into {table_id}")
        job = client.load_table_from_dataframe(context.dataframe, table_id, job_config=job_config)
        job.result()
        logging.info("BigQuery load complete.")
        return context


# ---------------------------------------------------------
# TASK REGISTRY
# ---------------------------------------------------------
TASK_REGISTRY = {
    "CsvExtractor": CsvExtractor,
    "RenameColumns": RenameColumns,
    "AddAuditColumns": AddAuditColumns,
    "BigQueryLoader": BigQueryLoader,
}


# ---------------------------------------------------------
# EXECUTOR
# ---------------------------------------------------------
class PipelineExecutor:
    def __init__(self, config_path, runtime_parameters):
        self.runtime_parameters = runtime_parameters
        with open(config_path) as f:
            self.config = json.load(f)

    def run(self):
        context = PipelineContext()
        context.runtime_parameters = self.runtime_parameters

        extract_task = TASK_REGISTRY[self.config["extract"]["class_name"]]()
        context = extract_task.execute(context)

        for transform in self.config["transformations"]:
            cls = TASK_REGISTRY[transform["class_name"]]
            task = cls(transform.get("parameters", {}))
            context = task.execute(context)

        load_cfg = self.config["load"]
        loader = TASK_REGISTRY[load_cfg["class_name"]](load_cfg.get("parameters", {}))
        loader.execute(context)


# ---------------------------------------------------------
# ENTRYPOINT
# ---------------------------------------------------------
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--input-url", required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--table", required=True)
    args = parser.parse_args()

    runtime_parameters = {
        "input_url": args.input_url,
        "project": args.project,
        "dataset": args.dataset,
        "table": args.table,
    }

    executor = PipelineExecutor(config_path=args.config, runtime_parameters=runtime_parameters)
    executor.run()
```

`requirements.txt`:

```
pandas==2.3.0
pyarrow==21.0.0
google-cloud-bigquery==3.35.0
requests==2.32.4
```

---

## 6a. Authenticating BigQuery Explicitly via Command-Line Parameters

`bigquery.Client()` with no arguments relies on **Application Default Credentials (ADC)** — it searches, in order: the `GOOGLE_APPLICATION_CREDENTIALS` env var, then `gcloud auth application-default login` cached credentials, then GCE/GKE metadata server. If none of those resolve (common on Windows when `gcloud auth application-default login` was run in a different shell, or a fresh venv doesn't inherit it), you get:

```
google.auth.exceptions.DefaultCredentialsError: Your default credentials were not found.
```

To make auth explicit and portable across local runs, Docker, and Argo, add a `--credentials` argument that points at a service account JSON key and pass it through to the client directly, instead of depending on ambient discovery.

### 6a.1 Update `main.py`

```python
import argparse
import json
import logging

import pandas as pd
from google.cloud import bigquery
from google.oauth2 import service_account
```

Update `BigQueryLoader` to accept credentials from the context:

```python
class BigQueryLoader(EtlBase):
    def execute(self, context):
        client = bigquery.Client(
            project=context.runtime_parameters["project"],
            credentials=context.runtime_parameters.get("credentials"),  # None -> falls back to ADC
        )

        dataset = context.runtime_parameters["dataset"]
        table = context.runtime_parameters["table"]
        table_id = f"{context.runtime_parameters['project']}.{dataset}.{table}"

        job_config = bigquery.LoadJobConfig(
            write_disposition=self.parameters.get("write_disposition", "WRITE_APPEND")
        )

        logging.info(f"Loading into {table_id}")
        job = client.load_table_from_dataframe(context.dataframe, table_id, job_config=job_config)
        job.result()
        logging.info("BigQuery load complete.")
        return context
```

Update the entrypoint to accept `--credentials` and build a `Credentials` object explicitly when supplied:

```python
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--input-url", required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--table", required=True)
    parser.add_argument(
        "--credentials",
        required=False,
        default=None,
        help="Path to a GCP service account JSON key file. If omitted, falls back to Application Default Credentials.",
    )
    args = parser.parse_args()

    creds = None
    if args.credentials:
        logging.info(f"Loading credentials from {args.credentials}")
        creds = service_account.Credentials.from_service_account_file(
            args.credentials,
            scopes=["https://www.googleapis.com/auth/bigquery"],
        )

    runtime_parameters = {
        "input_url": args.input_url,
        "project": args.project,
        "dataset": args.dataset,
        "table": args.table,
        "credentials": creds,
    }

    executor = PipelineExecutor(config_path=args.config, runtime_parameters=runtime_parameters)
    executor.run()
```

`--credentials` is optional by design: omit it and the client falls back to ADC (useful on GKE with Workload Identity, where you want *no* key file at all). Supply it and you get fully explicit, portable auth that doesn't depend on any shell state.

### 6a.2 Create a service account key (one-time setup)

```bash
gcloud iam service-accounts create etl-runtime-sa \
    --display-name="ETL Runtime Service Account"

gcloud projects add-iam-policy-binding zsgbigquery1 \
    --member="serviceAccount:etl-runtime-sa@zsgbigquery1.iam.gserviceaccount.com" \
    --role="roles/bigquery.dataEditor"

gcloud projects add-iam-policy-binding zsgbigquery1 \
    --member="serviceAccount:etl-runtime-sa@zsgbigquery1.iam.gserviceaccount.com" \
    --role="roles/bigquery.jobUser"

gcloud iam service-accounts keys create ./sa-key.json \
    --iam-account=etl-runtime-sa@zsgbigquery1.iam.gserviceaccount.com
```

Keep `sa-key.json` out of Git — add it to `.gitignore` and `.dockerignore`. Treat it as a secret.

### 6a.3 Run locally with the key passed explicitly

```bash
python main.py \
    --config config/customer_ingestion.json \
    --input-url https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/customers.csv \
    --project zsgbigquery1 \
    --dataset cdw1 \
    --table customer_raw \
    --credentials C:\1siddh\0devops\0kubernetes\generic-etl-runtime\sa-key.json
```

This bypasses ADC discovery entirely — no `gcloud auth application-default login` needed for this run.

**If you'd rather fix ADC instead of using a key file:** run this in the *exact same shell* you're launching Python from (a new PowerShell/cmd window after `gcloud auth` finishing elsewhere won't pick it up):

```powershell
gcloud auth application-default login
gcloud auth application-default print-access-token   # sanity check it resolves
```

On Windows this writes to `%APPDATA%\gcloud\application_default_credentials.json`. If `google.auth.default()` still fails after that, explicitly set the env var for the session:

```powershell
$env:GOOGLE_APPLICATION_CREDENTIALS = "$env:APPDATA\gcloud\application_default_credentials.json"
```

### 6a.4 Run in Docker with the key mounted and passed as a CLI arg

Mount the key file into the container and pass its **in-container path** via `--credentials`:

```bash
docker run \
    -v /path/to/sa-key.json:/secrets/sa-key.json:ro \
    generic-etl:1.0 \
    --config config/customer_ingestion.json \
    --input-url https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/customers.csv \
    --project zsgbigquery1 \
    --dataset cdw1 \
    --table customer_raw \
    --credentials /secrets/sa-key.json
```

On Windows (PowerShell), the mount syntax is:

```powershell
docker run `
    -v C:\1siddh\0devops\0kubernetes\generic-etl-runtime\sa-key.json:/secrets/sa-key.json:ro `
    generic-etl:1.0 `
    --config config/customer_ingestion.json `
    --input-url https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/customers.csv `
    --project zsgbigquery1 `
    --dataset cdw1 `
    --table customer_raw `
    --credentials /secrets/sa-key.json
```

This replaces the earlier `-v $HOME/.config/gcloud:/root/.config/gcloud` approach (which relied on mounting your entire local ADC cache) with a single, explicit, minimal-scope key — cleaner for containers since it doesn't depend on the host having `gcloud` state at all.

### 6a.5 In Argo / GKE: prefer Workload Identity over key files

Mounting a static key into a Kubernetes pod works but is the weaker option (long-lived secret, manual rotation). The stronger pattern for Argo on GKE is **Workload Identity**, which lets the pod's Kubernetes service account impersonate a GCP service account with no key file at all — in that case, omit `--credentials` and let `bigquery.Client()` fall back to ADC, which resolves automatically via the metadata server:

```bash
gcloud iam service-accounts add-iam-policy-binding \
    etl-runtime-sa@zsgbigquery1.iam.gserviceaccount.com \
    --role roles/iam.workloadIdentityUser \
    --member "serviceAccount:zsgbigquery1.svc.id.goog[argo/etl-runtime-ksa]"

kubectl annotate serviceaccount etl-runtime-ksa \
    -n argo \
    iam.gke.io/gcp-service-account=etl-runtime-sa@zsgbigquery1.iam.gserviceaccount.com
```

Then reference `etl-runtime-ksa` as the `serviceAccountName` in the Argo Workflow template:

```yaml
templates:
  - name: run-etl
    serviceAccountName: etl-runtime-ksa
    container:
      image: australia-southeast1-docker.pkg.dev/zsgbigquery1/etl-runtime/generic-etl:1.0
      args:
        - "--config"
        - "config/customer_ingestion.json"
        - "--input-url"
        - "{{workflow.parameters.input-url}}"
        - "--project"
        - "zsgbigquery1"
        - "--dataset"
        - "{{workflow.parameters.dataset}}"
        - "--table"
        - "{{workflow.parameters.table}}"
        # no --credentials needed — Workload Identity resolves ADC automatically
```

**If you must use a key file in Argo instead** (e.g. Workload Identity isn't set up yet), store it as a Kubernetes Secret and mount it as a volume, then pass the mount path via `--credentials`:

```bash
kubectl create secret generic etl-sa-key \
    --from-file=sa-key.json=./sa-key.json \
    -n argo
```

```yaml
templates:
  - name: run-etl
    container:
      image: australia-southeast1-docker.pkg.dev/zsgbigquery1/etl-runtime/generic-etl:1.0
      args:
        - "--config"
        - "config/customer_ingestion.json"
        - "--input-url"
        - "{{workflow.parameters.input-url}}"
        - "--project"
        - "zsgbigquery1"
        - "--dataset"
        - "{{workflow.parameters.dataset}}"
        - "--table"
        - "{{workflow.parameters.table}}"
        - "--credentials"
        - "/secrets/sa-key.json"
      volumeMounts:
        - name: sa-key
          mountPath: /secrets
          readOnly: true
    volumes:
      - name: sa-key
        secret:
          secretName: etl-sa-key
```

### 6a.6 Summary — which approach for which environment

| Environment | Recommended auth | How |
|---|---|---|
| Local dev (fast iteration) | `--credentials <path-to-key.json>` | Explicit, no shell-state dependency |
| Local dev (already have ADC working) | Omit `--credentials` | Falls back to `gcloud auth application-default login` cache |
| Docker (local testing) | `-v key.json:/secrets/key.json` + `--credentials /secrets/key.json` | Minimal, portable, no host `gcloud` state needed |
| Argo on GKE (production) | Workload Identity, omit `--credentials` | No key file to leak or rotate |
| Argo on GKE (interim/no Workload Identity yet) | Kubernetes Secret volume + `--credentials /secrets/sa-key.json` | Works but requires manual key rotation |

---

## 7. Develop and Test Locally (before touching Docker)

Fast local iteration catches logic bugs without paying the Docker build tax each time.

### 7.1 Environment setup

```bash
cd generic-etl-runtime
python3 -m venv venv
source venv/bin/activate      # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### 7.2 Authenticate to GCP

```bash
gcloud auth application-default login
gcloud config set project my-project
```

### 7.3 Run the script directly

```bash
python main.py \
    --config config/customer_ingestion.json \
    --input-url https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/customers.csv \
    --project my-project \
    --dataset raw_zone \
    --table customer_raw
```

### 7.4 Verify the load

```bash
bq query --use_legacy_sql=false \
  'SELECT * FROM `my-project.raw_zone.customer_raw` LIMIT 10'
```

### 7.5 Prove the pattern is actually generic

Copy the config and change only the mapping — no code changes:

```bash
cp config/customer_ingestion.json config/orders_ingestion.json
# edit the "mapping" and "table" values
python main.py --config config/orders_ingestion.json \
    --input-url <orders-csv-url> --project my-project \
    --dataset raw_zone --table orders_raw
```

If this second pipeline runs without modifying `main.py`, the config-driven design is validated.

### 7.6 Test failure paths on purpose

- Reference a `class_name` that isn't in `TASK_REGISTRY` → confirms you get a clear `KeyError`, not a silent failure.
- Point `--input-url` at a bad URL → confirms the extractor fails loudly.
- Omit a required config key (e.g. `mapping`) → confirms a `KeyError` surfaces with the missing key name.

Seeing these once locally means you'll recognize them instantly in Argo pod logs later.

---

## 8. Package as a Container

`Dockerfile`:

```dockerfile
FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENTRYPOINT ["python", "main.py"]
```

### 8.1 Build

```bash
docker build -t generic-etl:1.0 .
```

### 8.2 Run with credentials

Two options — see **Section 6a** for full detail:

**Option A — mount your whole local ADC cache** (quick, but couples the container to host `gcloud` state):

```bash
docker run \
    -v $HOME/.config/gcloud:/root/.config/gcloud \
    generic-etl:1.0 \
    --config config/customer_ingestion.json \
    --input-url https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/customers.csv \
    --project my-project \
    --dataset raw_zone \
    --table customer_raw
```

**Option B — mount a single service account key and pass it explicitly** (recommended, minimal-scope, portable to any host):

```bash
docker run \
    -v /path/to/sa-key.json:/secrets/sa-key.json:ro \
    generic-etl:1.0 \
    --config config/customer_ingestion.json \
    --input-url https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/customers.csv \
    --project my-project \
    --dataset raw_zone \
    --table customer_raw \
    --credentials /secrets/sa-key.json
```

### 8.3 If the container run fails but the bare `python` run worked

| Symptom | Likely cause |
|---|---|
| `FileNotFoundError: config/...` | `config/` wasn't copied — check `.dockerignore` and that `COPY . .` ran after adding the file |
| Auth / permission errors | `/root/.config/gcloud` mount path doesn't match the image's `$HOME` |
| `ImportError` / version mismatch | Local venv has packages not pinned in `requirements.txt` |

---

## 9. Push to Artifact Registry

```bash
gcloud artifacts repositories create etl-runtime \
    --repository-format=docker \
    --location=australia-southeast1

gcloud auth configure-docker australia-southeast1-docker.pkg.dev

docker build -t australia-southeast1-docker.pkg.dev/my-project/etl-runtime/generic-etl:1.0 .
docker push australia-southeast1-docker.pkg.dev/my-project/etl-runtime/generic-etl:1.0
```

---

## 10. Deploy to Argo Workflows on GCP

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Workflow
metadata:
  generateName: customer-etl-
spec:
  entrypoint: run-etl
  arguments:
    parameters:
      - name: input-url
        value: "https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/customers.csv"
      - name: dataset
        value: "raw_zone"
      - name: table
        value: "customer_raw"

  templates:
    - name: run-etl
      container:
        image: australia-southeast1-docker.pkg.dev/my-project/etl-runtime/generic-etl:1.0
        args:
          - "--config"
          - "config/customer_ingestion.json"
          - "--input-url"
          - "{{workflow.parameters.input-url}}"
          - "--project"
          - "my-project"
          - "--dataset"
          - "{{workflow.parameters.dataset}}"
          - "--table"
          - "{{workflow.parameters.table}}"
```

Submit:

```bash
argo submit customer-etl-workflow.yaml -n argo --watch
```

### 10.1 Before wiring up real pipelines, verify

- The GKE node's / workload's service account has `BigQuery Data Editor` and `BigQuery Job User` roles on the target dataset (this replaces the mounted local credentials from Docker testing — Argo pods won't have your laptop's `~/.config/gcloud`).
- Parameter templating (`{{workflow.parameters.x}}`) resolves as expected — check the pod's actual launch args via `argo get <workflow-name>`.
- Network egress from the cluster can reach the CSV source URL.

---

## 11. Recommended Test Sequence

Each stage isolates a different class of bug, so work through them in order rather than jumping straight to Argo:

1. **Bare `python main.py` run** → catches logic bugs (transforms, config parsing).
2. **`docker run` locally** → catches packaging/image bugs (missing files, dependency drift).
3. **Push to Artifact Registry** → catches registry auth/permission issues.
4. **Argo submission** → catches cluster-specific issues (RBAC, networking, parameter templating).

---

## 12. Production Evolution

This demo covers one ingestion pattern (CSV → BigQuery). The same runtime scales to more sources and a curated layer by adding new task classes to the registry — the container and executor logic stay untouched:

```
GitHub
   │
config.json
   │
Argo Workflow
   │
Generic ETL Runtime
   │
┌───────────────┬──────────────┬─────────────┐
│               │              │
CSV            API            SFTP
│               │              │
└───────────────┴──────────────┘
        │
        ▼
   Transform
        │
        ▼
  BigQuery Raw Zone
        │
        ▼
 dbt / Spark / SQL
        │
        ▼
  Curated Tables
```

**The invariant across all pipelines:** only `config.json`, workflow parameters, source URL, and destination table change. The container image is built once and reused indefinitely.
