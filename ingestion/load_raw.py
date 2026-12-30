"""Load new raw files from Cloud Storage into BigQuery raw tables.

This is the step between "files in the bucket" and "tables dbt can query".
dbt only reads tables, so every file the ingestion scripts write has to be
loaded into BigQuery first.

How it works:
  1. For each dataset below, list its files in the bucket.
  2. Compare against raw._load_manifest, the list of files already loaded.
  3. Load only the new files, with a BigQuery load job (free; copying files
     into tables doesn't count against query quotas).
  4. Record the loaded files in the manifest.

Two load modes:
  APPEND   Add new files' rows to the table. For small datasets where history
           only exists if we keep it (rosters, trending, transactions...).
  REPLACE  Overwrite the table with the newest file only. For large datasets
           that are full copies each time: nflverse republishes the whole
           season, and Sleeper's player list is 12,000 players per fetch.
           Appending those would grow raw by millions of rows a month. The
           files stay in the bucket, and dbt snapshots keep the change history.

Run:          python -m ingestion.load_raw
Preview only: python -m ingestion.load_raw --dry-run
Needs GCS_BUCKET, GCP_PROJECT_ID (or GOOGLE_CLOUD_PROJECT) and BQ_LOCATION.
"""

import argparse
import os

from ingestion.common import utc_now

APPEND, REPLACE = "APPEND", "REPLACE"

# (source, dataset) -> load mode. The bucket path is <source>/<dataset>/...
# and the table is raw.<source>__<dataset>.
DATASETS = {
    ("sleeper", "state"): APPEND,
    ("sleeper", "players"): REPLACE,
    ("sleeper", "trending_add"): APPEND,
    ("sleeper", "trending_drop"): APPEND,
    ("sleeper", "league"): APPEND,
    ("sleeper", "league_users"): APPEND,
    ("sleeper", "rosters"): APPEND,
    ("sleeper", "matchups"): APPEND,
    ("sleeper", "transactions"): APPEND,
    ("sleeper", "draft_picks"): APPEND,
    ("nflverse", "snap_counts"): REPLACE,
    ("nflverse", "player_stats"): REPLACE,
    ("nflverse", "injuries"): REPLACE,
    ("nflverse", "depth_charts"): REPLACE,
    ("nflverse", "rosters"): REPLACE,
    ("x", "posts"): APPEND,
}

RAW_DATASET = "raw"
MANIFEST_TABLE = "_load_manifest"


def jsonl_schema():
    """Schema for every Sleeper and X table.

    The ingestion scripts wrap each API record as
        {"_loaded_at": ..., <optional metadata>, "record": {...}}
    so every JSON table shares these columns. "record" is a JSON column:
    BigQuery stores the API response whole, and dbt staging models pull out
    the fields they need. Metadata a dataset doesn't have is left empty.
    """
    from google.cloud import bigquery
    return [
        bigquery.SchemaField("_loaded_at", "TIMESTAMP"),
        bigquery.SchemaField("league_id", "STRING"),
        bigquery.SchemaField("week", "INT64"),
        bigquery.SchemaField("lookback_hours", "INT64"),
        bigquery.SchemaField("record", "JSON"),
    ]


class Loader:
    def __init__(self, project: str, bucket: str, location: str, dry_run: bool = False):
        from google.cloud import bigquery, storage
        self.bq = bigquery.Client(project=project, location=location)
        self.gcs = storage.Client(project=project)
        self.project, self.bucket, self.dry_run = project, bucket, dry_run
        self.manifest_id = f"{project}.{RAW_DATASET}.{MANIFEST_TABLE}"

    # ---- manifest -------------------------------------------------------
    def ensure_manifest(self) -> None:
        from google.cloud import bigquery
        table = bigquery.Table(self.manifest_id, schema=[
            bigquery.SchemaField("source_uri", "STRING"),
            bigquery.SchemaField("target_table", "STRING"),
            bigquery.SchemaField("load_mode", "STRING"),
            bigquery.SchemaField("loaded_at", "TIMESTAMP"),
        ])
        self.bq.create_table(table, exists_ok=True)

    def already_loaded(self) -> set[str]:
        rows = self.bq.query(f"SELECT source_uri FROM `{self.manifest_id}`").result()
        return {r.source_uri for r in rows}

    def record_loaded(self, uris: list[str], table_id: str, mode: str) -> None:
        # A load job (not a streaming insert) keeps this free.
        from google.cloud import bigquery
        now = utc_now().isoformat()
        rows = [{"source_uri": u, "target_table": table_id, "load_mode": mode,
                 "loaded_at": now} for u in uris]
        job = self.bq.load_table_from_json(
            rows, self.manifest_id,
            job_config=bigquery.LoadJobConfig(write_disposition="WRITE_APPEND"))
        job.result()

    # ---- loading --------------------------------------------------------
    def list_files(self, source: str, dataset: str) -> list[str]:
        prefix = f"{source}/{dataset}/"
        uris = [f"gs://{self.bucket}/{b.name}"
                for b in self.gcs.list_blobs(self.bucket, prefix=prefix)
                if b.name.endswith((".jsonl", ".parquet"))]
        # File paths contain the date and time (dt=YYYY-MM-DD/name_HHMMSS),
        # so sorting by name sorts by when they were fetched.
        return sorted(uris)

    def job_config(self, uris: list[str], mode: str):
        from google.cloud import bigquery
        write = "WRITE_TRUNCATE" if mode == REPLACE else "WRITE_APPEND"
        if uris[0].endswith(".parquet"):
            # Parquet carries its own column types, so no schema is needed.
            # On REPLACE the table takes the new file's schema, so a column
            # nflverse adds midseason just appears.
            return bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.PARQUET,
                write_disposition=write,
            )
        return bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            schema=jsonl_schema(),
            ignore_unknown_values=True,
            write_disposition=write,
            # Splitting the table by load day means queries that filter on
            # _loaded_at only read the days they need.
            time_partitioning=bigquery.TimePartitioning(field="_loaded_at"),
        )

    def load_dataset(self, source: str, dataset: str, mode: str, loaded: set[str]) -> str:
        table_id = f"{self.project}.{RAW_DATASET}.{source}__{dataset}"
        files = self.list_files(source, dataset)
        if not files:
            return "no files in bucket yet"

        if mode == REPLACE:
            newest = files[-1]
            todo = [] if newest in loaded else [newest]
        else:
            todo = [f for f in files if f not in loaded]
        if not todo:
            return "up to date"
        if self.dry_run:
            return f"would load {len(todo)} file(s) ({mode})"

        job = self.bq.load_table_from_uri(todo, table_id, job_config=self.job_config(todo, mode))
        job.result()  # waits, and raises if BigQuery rejected the load
        self.record_loaded(todo, table_id, mode)
        return f"loaded {len(todo)} file(s), {job.output_rows} rows ({mode})"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true",
                        help="show what would be loaded without loading it")
    args = parser.parse_args()

    project = os.getenv("GCP_PROJECT_ID") or os.getenv("GOOGLE_CLOUD_PROJECT")
    bucket = os.getenv("GCS_BUCKET")
    location = os.getenv("BQ_LOCATION", "us-east1")
    if not project or not bucket:
        raise SystemExit("Set GCS_BUCKET and GCP_PROJECT_ID (or GOOGLE_CLOUD_PROJECT).")

    loader = Loader(project, bucket, location, dry_run=args.dry_run)
    print(f"Loading gs://{bucket} into {project}.{RAW_DATASET} ({location})"
          + ("  [dry run]" if args.dry_run else ""))
    if args.dry_run:
        # A dry run changes nothing, so it doesn't create the manifest either.
        from google.api_core.exceptions import NotFound
        try:
            loaded = loader.already_loaded()
        except NotFound:
            loaded = set()
    else:
        loader.ensure_manifest()
        loaded = loader.already_loaded()

    failures = []
    for (source, dataset), mode in DATASETS.items():
        name = f"{source}__{dataset}"
        try:
            print(f"  {name:<28} {loader.load_dataset(source, dataset, mode, loaded)}")
        except Exception as err:
            print(f"  {name:<28} FAILED: {err}")
            failures.append(name)

    if failures:
        raise SystemExit(f"Load failed for: {', '.join(failures)}")


if __name__ == "__main__":
    main()
