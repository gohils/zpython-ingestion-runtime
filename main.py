"""
Generic ETL Runtime
====================
A single, config-driven ETL runner. Pipeline behavior (extract -> transform -> load)
is declared in a JSON config file; runtime parameters (source URL, project, dataset,
table, credentials) are supplied via command-line arguments.

Config loading:
    --config accepts EITHER a local file path OR an http(s):// URL (e.g. a GitHub
    raw file), exactly like --input-url already does for the source CSV. This means
    new pipelines can be added by pushing a new config.json to a repo -- no image
    rebuild required.

        Local file : --config config/customer_ingestion.json
        Remote URL : --config https://raw.githubusercontent.com/.../customer_ingestion.json

Authentication:
    A single service account JSON key file is used consistently across every
    environment this container runs in:

        Local dev       -> --credentials ./sa-key.json
        Docker (local)  -> -v sa-key.json:/secrets/sa-key.json:ro --credentials /secrets/sa-key.json
        Argo demo (GCP) -> K8s Secret mounted as a volume, --credentials /secrets/sa-key.json

    python main.py \
        --config https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/config/customer_ingestion.json \
        --input-url https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/customers.csv \
        --project zsgbigquery1 --dataset cdw1 --table customer_raw \
        --credentials /c/temp/gcp/gcp-sa-key.json

    NOTE: for a production deployment (not this demo), the standard next step is
    to replace the mounted key with GKE Workload Identity, removing the key file
    entirely. See the developer guide for that migration.

Logging:
    Every stage of the pipeline (extract, each transformation, load) logs a clear
    start/finish banner to the console, including the source file name, row counts
    before/after, and the target BigQuery table -- so progress is visible end to
    end in `docker logs`, Argo pod logs, or a bare terminal run.
"""

import argparse
import json
import logging
import time
from urllib.parse import urlparse

import pandas as pd
import requests
from google.cloud import bigquery
from google.oauth2 import service_account

BIGQUERY_SCOPES = ["https://www.googleapis.com/auth/bigquery"]

STAGE_DIVIDER = "-" * 60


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
        file_name = urlparse(url).path.rsplit("/", 1)[-1] or url

        logging.info(STAGE_DIVIDER)
        logging.info(f"STAGE [EXTRACT] START  | task=CsvExtractor | source_file={file_name}")
        logging.info(f"  full url: {url}")

        start = time.time()
        df = pd.read_csv(url)
        elapsed = time.time() - start

        context.dataframe = df
        context.metadata["record_count"] = len(df)
        context.metadata["source_file"] = file_name

        logging.info(
            f"STAGE [EXTRACT] DONE   | rows={len(df)} | columns={list(df.columns)} "
            f"| elapsed={elapsed:.2f}s"
        )
        return context


# ==========================================================
# TRANSFORM
# ==========================================================
class RenameColumns(EtlBase):
    def execute(self, context):
        mapping = self.parameters["mapping"]

        logging.info(STAGE_DIVIDER)
        logging.info(f"STAGE [TRANSFORM] START | task=RenameColumns | mapping={mapping}")

        before_cols = list(context.dataframe.columns)
        context.dataframe = context.dataframe.rename(columns=mapping)
        after_cols = list(context.dataframe.columns)

        logging.info(f"  columns before: {before_cols}")
        logging.info(f"  columns after:  {after_cols}")
        logging.info(f"STAGE [TRANSFORM] DONE  | task=RenameColumns | rows={len(context.dataframe)}")
        return context


class AddAuditColumns(EtlBase):
    def execute(self, context):
        source = self.parameters["source_system"]

        logging.info(STAGE_DIVIDER)
        logging.info(f"STAGE [TRANSFORM] START | task=AddAuditColumns | source_system={source}")

        context.dataframe["ingestion_timestamp"] = pd.Timestamp.utcnow()
        context.dataframe["source_system"] = source

        logging.info(
            f"STAGE [TRANSFORM] DONE  | task=AddAuditColumns | "
            f"columns={list(context.dataframe.columns)} | rows={len(context.dataframe)}"
        )
        return context


# ==========================================================
# LOAD
# ==========================================================
class BigQueryLoader(EtlBase):
    def execute(self, context):
        project = context.runtime_parameters["project"]
        dataset = context.runtime_parameters["dataset"]
        table = context.runtime_parameters["table"]
        table_id = f"{project}.{dataset}.{table}"
        write_disposition = self.parameters.get("write_disposition", "WRITE_APPEND")
        row_count = len(context.dataframe)

        logging.info(STAGE_DIVIDER)
        logging.info(
            f"STAGE [LOAD] START     | task=BigQueryLoader | target_table={table_id} "
            f"| write_disposition={write_disposition} | rows_to_load={row_count}"
        )

        client = bigquery.Client(project=project, credentials=context.runtime_parameters["credentials"])
        job_config = bigquery.LoadJobConfig(write_disposition=write_disposition)

        start = time.time()
        job = client.load_table_from_dataframe(context.dataframe, table_id, job_config=job_config)
        job.result()
        elapsed = time.time() - start

        context.metadata["target_table"] = table_id
        context.metadata["rows_loaded"] = row_count

        logging.info(
            f"STAGE [LOAD] DONE      | target_table={table_id} | rows_loaded={row_count} "
            f"| elapsed={elapsed:.2f}s"
        )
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
# CONFIG LOADING (local file OR remote URL)
# ==========================================================
def is_url(path_or_url):
    return path_or_url.startswith("http://") or path_or_url.startswith("https://")


def load_pipeline_config(config_path):
    """
    Load and parse config.json from either a local filesystem path or an
    http(s):// URL (e.g. a GitHub raw file). Mirrors how --input-url already
    works for the source CSV -- same idea, applied to the pipeline definition
    itself, so new pipelines can be shipped via config alone, no image rebuild.
    """
    logging.info(STAGE_DIVIDER)
    if is_url(config_path):
        logging.info(f"STAGE [CONFIG] START   | source=remote | url={config_path}")
        start = time.time()
        response = requests.get(config_path, timeout=30)
        response.raise_for_status()
        config = json.loads(response.text)
        elapsed = time.time() - start
        logging.info(
            f"STAGE [CONFIG] DONE    | pipeline_name={config.get('pipeline_name')} "
            f"| elapsed={elapsed:.2f}s"
        )
    else:
        logging.info(f"STAGE [CONFIG] START   | source=local | path={config_path}")
        start = time.time()
        with open(config_path) as f:
            config = json.load(f)
        elapsed = time.time() - start
        logging.info(
            f"STAGE [CONFIG] DONE    | pipeline_name={config.get('pipeline_name')} "
            f"| elapsed={elapsed:.2f}s"
        )
    return config


# ==========================================================
# EXECUTOR
# ==========================================================
class PipelineExecutor:
    def __init__(self, config_path, runtime_parameters):
        self.runtime_parameters = runtime_parameters
        self.config_path = config_path
        self.config = load_pipeline_config(config_path)

    def run(self):
        pipeline_name = self.config.get("pipeline_name", "unnamed_pipeline")
        overall_start = time.time()

        logging.info("=" * 60)
        logging.info(f"PIPELINE START | name={pipeline_name} | config={self.config_path}")
        logging.info(f"  input_url={self.runtime_parameters['input_url']}")
        logging.info(
            f"  target={self.runtime_parameters['project']}."
            f"{self.runtime_parameters['dataset']}."
            f"{self.runtime_parameters['table']}"
        )
        logging.info("=" * 60)

        context = PipelineContext()
        context.runtime_parameters = self.runtime_parameters

        # --- Extract ---
        extract_task = TASK_REGISTRY[self.config["extract"]["class_name"]]()
        context = extract_task.execute(context)

        # --- Transform (0..N steps) ---
        total_transforms = len(self.config["transformations"])
        for i, transform in enumerate(self.config["transformations"], start=1):
            cls = TASK_REGISTRY[transform["class_name"]]
            task = cls(transform.get("parameters", {}))
            logging.info(f"  (transform step {i} of {total_transforms})")
            context = task.execute(context)

        # --- Load ---
        load_cfg = self.config["load"]
        loader = TASK_REGISTRY[load_cfg["class_name"]](load_cfg.get("parameters", {}))
        context = loader.execute(context)

        overall_elapsed = time.time() - overall_start

        logging.info("=" * 60)
        logging.info(
            f"PIPELINE COMPLETE | name={pipeline_name} "
            f"| source_file={context.metadata.get('source_file')} "
            f"| target_table={context.metadata.get('target_table')} "
            f"| rows_loaded={context.metadata.get('rows_loaded')} "
            f"| total_elapsed={overall_elapsed:.2f}s"
        )
        logging.info("=" * 60)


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
    parser.add_argument(
        "--config",
        required=True,
        help=(
            "Path to the pipeline config.json. Accepts a local file path "
            "(config/customer_ingestion.json) OR an http(s):// URL "
            "(e.g. a GitHub raw file)."
        ),
    )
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