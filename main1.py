"""
Generic ETL Runtime
====================
A single, config-driven ETL runner. Pipeline behavior (extract -> transform -> load)
is declared in a JSON config file; runtime parameters (source URL, project, dataset,
table, credentials) are supplied via command-line arguments.

Authentication:
    A single service account JSON key file is used consistently across every
    environment this container runs in:

        Local dev       -> --credentials ./sa-key.json
        Docker (local)  -> -v sa-key.json:/secrets/sa-key.json:ro --credentials /secrets/sa-key.json
        Argo demo (GCP) -> K8s Secret mounted as a volume, --credentials /secrets/sa-key.json

python main.py --config config/customer_ingestion.json \
    --input-url https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/customers.csv \
    --project zsgbigquery1 --dataset cdw1 --table customer_raw \
    --credentials /c/temp/gcp/gcp-sa-key.json

    NOTE: for a production deployment (not this demo), the standard next step is
    to replace the mounted key with GKE Workload Identity, removing the key file
    entirely. See the developer guide for that migration.
"""

import argparse
import json
import logging

import pandas as pd
from google.cloud import bigquery
from google.oauth2 import service_account

BIGQUERY_SCOPES = ["https://www.googleapis.com/auth/bigquery"]


# ==========================================================
# CONTEXT
# ==========================================================
class PipelineContext:
    def __init__(self):
        self.dataframe = None
        self.runtime_parameters = {}
        self.metadata = {}


# ==========================================================
# BASE CLASS
# ==========================================================
class EtlBase:
    def __init__(self, parameters=None):
        self.parameters = parameters or {}

    def execute(self, context):
        raise NotImplementedError


# ==========================================================
# EXTRACT
# ==========================================================
class CsvExtractor(EtlBase):
    def execute(self, context):
        url = context.runtime_parameters["input_url"]
        logging.info(f"Downloading file: {url}")
        df = pd.read_csv(url)
        context.dataframe = df
        context.metadata["record_count"] = len(df)
        return context


# ==========================================================
# TRANSFORM
# ==========================================================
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


# ==========================================================
# LOAD
# ==========================================================
class BigQueryLoader(EtlBase):
    def execute(self, context):
        client = bigquery.Client(
            project=context.runtime_parameters["project"],
            credentials=context.runtime_parameters["credentials"],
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


# ==========================================================
# TASK REGISTRY
# ==========================================================
TASK_REGISTRY = {
    "CsvExtractor": CsvExtractor,
    "RenameColumns": RenameColumns,
    "AddAuditColumns": AddAuditColumns,
    "BigQueryLoader": BigQueryLoader,
}


# ==========================================================
# EXECUTOR
# ==========================================================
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


# ==========================================================
# GOOGLE AUTHENTICATION
# ==========================================================
def load_service_account_credentials(key_path):
    """
    Load a service account JSON key file and return a Credentials object.
    Used identically across local, Docker, and Argo -- the only thing that
    changes between environments is the filesystem path passed in.
    """
    logging.info(f"Loading service account credentials from: {key_path}")
    try:
        return service_account.Credentials.from_service_account_file(
            key_path, scopes=BIGQUERY_SCOPES
        )
    except FileNotFoundError:
        raise SystemExit(
            f"ERROR: credentials file not found at '{key_path}'. "
            f"Pass a valid path with --credentials."
        )
    except ValueError as exc:
        raise SystemExit(
            f"ERROR: '{key_path}' is not a valid service account JSON key file: {exc}"
        )


# ==========================================================
# ENTRYPOINT
# ==========================================================
def parse_args():
    parser = argparse.ArgumentParser(description="Generic config-driven ETL runtime")
    parser.add_argument("--config", required=True, help="Path to the pipeline config.json")
    parser.add_argument("--input-url", required=True, help="Source CSV URL")
    parser.add_argument("--project", required=True, help="GCP project ID")
    parser.add_argument("--dataset", required=True, help="BigQuery dataset name")
    parser.add_argument("--table", required=True, help="BigQuery table name")
    parser.add_argument(
        "--credentials",
        required=True,
        help=(
            "Path to a GCP service account JSON key file. Used consistently across "
            "local, Docker, and Argo. Example: ./sa-key.json (local), "
            "/secrets/sa-key.json (Docker/Argo)."
        ),
    )
    return parser.parse_args()


def main():
    logging.basicConfig(level=logging.INFO, format="%(levelname)s:%(name)s:%(message)s")

    args = parse_args()

    credentials = load_service_account_credentials(args.credentials)

    runtime_parameters = {
        "input_url": args.input_url,
        "project": args.project,
        "dataset": args.dataset,
        "table": args.table,
        "credentials": credentials,
    }

    executor = PipelineExecutor(config_path=args.config, runtime_parameters=runtime_parameters)
    executor.run()


if __name__ == "__main__":
    main()