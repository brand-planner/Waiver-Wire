"""Shared helpers used by every ingestion script.

Two jobs live here:
  1. get_json()  - call an API politely (timeouts + retries).
  2. save_raw()  - write what we fetched to the raw layer, unchanged.

Where "the raw layer" is depends on one environment variable:
  - GCS_BUCKET set     -> files go to Google Cloud Storage (production).
  - GCS_BUCKET not set -> files go to ./data/raw on this computer (testing).
The rest of the code never needs to know which one is active.
"""

import io
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

GCS_BUCKET = os.getenv("GCS_BUCKET")
LOCAL_ROOT = Path(os.getenv("LOCAL_RAW_DIR", "data/raw"))


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def get_json(url: str, params: dict | None = None, headers: dict | None = None,
             retries: int = 3, timeout: int = 30):
    """GET a URL and return parsed JSON, retrying on temporary failures.

    Why retries: APIs occasionally hiccup (timeouts, 5xx errors). A daily job
    that dies on one blip means a missing day of data. We retry a few times,
    waiting longer each time ("exponential backoff").
    Why not retry 4xx errors: those mean *we* asked wrong (bad ID, bad key),
    and asking again won't fix it. 429 is the exception: it means "slow down".
    """
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, params=params, headers=headers, timeout=timeout)
            if resp.status_code == 429 or resp.status_code >= 500:
                raise requests.HTTPError(f"{resp.status_code} from {url}")
            resp.raise_for_status()
            return resp.json()
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as err:
            is_client_error = (
                isinstance(err, requests.HTTPError)
                and err.response is not None
                and 400 <= err.response.status_code < 500
                and err.response.status_code != 429
            )
            if is_client_error or attempt == retries:
                raise
            wait = 2 ** attempt
            print(f"  retry {attempt}/{retries - 1} in {wait}s: {err}")
            time.sleep(wait)


def raw_path(source: str, dataset: str, ext: str, ts: datetime, suffix: str = "") -> str:
    """Build the file path for one fetch.

    Example: sleeper/players/dt=2026-11-09/players_143005.jsonl

    The dt=YYYY-MM-DD folder is a convention called "Hive partitioning".
    BigQuery understands it, so later it can read just one day's files
    instead of scanning everything.

    The optional suffix keeps several files saved in the same second apart,
    e.g. one per week during a backfill.
    """
    return f"{source}/{dataset}/dt={ts:%Y-%m-%d}/{dataset}_{ts:%H%M%S}{suffix}.{ext}"


def _write_bytes(path: str, data: bytes, content_type: str) -> str:
    if GCS_BUCKET:
        from google.cloud import storage  # imported here so local runs don't need it
        blob = storage.Client().bucket(GCS_BUCKET).blob(path)
        blob.upload_from_string(data, content_type=content_type)
        return f"gs://{GCS_BUCKET}/{path}"
    local = LOCAL_ROOT / path
    local.parent.mkdir(parents=True, exist_ok=True)
    local.write_bytes(data)
    return str(local)


def save_records(source: str, dataset: str, records: list, ts: datetime,
                 extra: dict | None = None, suffix: str = "") -> str:
    """Save a list of JSON records as newline-delimited JSON (one record per line).

    Each line is wrapped like this:
        {"_loaded_at": "...", "record": { ...exactly what the API returned... }}

    Why wrap instead of saving the API's fields directly: API fields change,
    and some are nested or inconsistent. Keeping each record whole means
    BigQuery stores it in a single JSON column and nothing breaks when the
    API adds a field. dbt's staging models then pull out the fields we want.
    This is called "schema on read".
    """
    meta = {"_loaded_at": ts.isoformat(), **(extra or {})}
    lines = (json.dumps({**meta, "record": r}, separators=(",", ":")) for r in records)
    data = ("\n".join(lines) + "\n").encode("utf-8")
    where = _write_bytes(raw_path(source, dataset, "jsonl", ts, suffix), data,
                         "application/x-ndjson")
    print(f"  saved {len(records):>6} records -> {where}")
    return where


def save_parquet(source: str, dataset: str, df, ts: datetime) -> str:
    """Save a polars DataFrame as Parquet (used for nflverse, which is already tabular).

    Parquet keeps column types (numbers stay numbers) and is compact, and
    BigQuery loads it directly with no schema to define.
    """
    import polars as pl
    # BigQuery can't load a Parquet column whose type is "null" (every value
    # empty) or a categorical/enum type. Store those as plain text instead.
    fix = [c for c, t in df.schema.items()
           if t == pl.Null or isinstance(t, (pl.Categorical, pl.Enum))]
    if fix:
        df = df.with_columns([pl.col(c).cast(pl.Utf8) for c in fix])
    df = df.with_columns(pl.lit(ts).alias("_loaded_at"))
    buf = io.BytesIO()
    df.write_parquet(buf)
    where = _write_bytes(raw_path(source, dataset, "parquet", ts), buf.getvalue(),
                         "application/octet-stream")
    print(f"  saved {df.height:>6} rows    -> {where}")
    return where


def read_state(name: str) -> dict:
    """Read a small JSON 'bookmark' file, e.g. the newest X post we've already seen."""
    path = f"_state/{name}.json"
    if GCS_BUCKET:
        from google.cloud import storage
        blob = storage.Client().bucket(GCS_BUCKET).blob(path)
        return json.loads(blob.download_as_text()) if blob.exists() else {}
    local = LOCAL_ROOT / path
    return json.loads(local.read_text()) if local.exists() else {}


def write_state(name: str, state: dict) -> None:
    _write_bytes(f"_state/{name}.json", json.dumps(state).encode(), "application/json")
