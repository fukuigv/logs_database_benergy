"""Gold stage: clean the decoded log from silver into an analysis-ready table.

Silver holds one Parquet object with every decoded channel. This stage applies
only conservative, format-level cleaning -- sorting the time index, removing
duplicate timestamps and incomplete rows, and normalizing the column types to
float64 -- so the result is safe to aggregate without discarding measurements.
No domain filtering, thresholding or clipping happens here. The units captured
by the silver stage are read back out of the Parquet schema metadata and
re-attached to the cleaned table so they survive the transformation.
"""
import io
import json
import os

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from minio import Minio
from minio.error import S3Error

# The medallion layers this stage sits between.
SOURCE_BUCKET = "silver"
TARGET_BUCKET = "gold"

# The decoded table produced by the bronze to silver stage
SOURCE_OBJECT = "autoX_fsae_v2.parquet"

# The cleaned table this stage produces
TARGET_OBJECT = "autoX_fsae_v2_clean.parquet"

# The name of the time index, preserved across the transformation
TIME_INDEX = "time_s"

# Parquet metadata key holding the {channel name: unit} mapping
UNITS_KEY = b"units"

CONTENT_TYPE = "application/vnd.apache.parquet"


def ensure_bucket(client, name):
    # Make the bucket if it doesn't exist.
    found = client.bucket_exists(name)
    if not found:
        client.make_bucket(name)
        print("Created bucket", name)
    else:
        print("Bucket", name, "already exists")


def fetch_object(client, bucket, name):
    # Read the whole object into memory; the table is small enough and the
    # Parquet reader needs random access anyway.
    response = client.get_object(bucket, name)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def read_units(payload):
    # The silver stage stores units as JSON in the schema metadata; a table
    # written by anything else simply has no such key.
    schema = pq.read_schema(io.BytesIO(payload))
    metadata = schema.metadata or {}
    if UNITS_KEY not in metadata:
        return None
    return metadata[UNITS_KEY]


def clean(df):
    # Conservative cleaning only: order by time, keep one row per timestamp,
    # drop rows with any missing channel, and settle on one numeric type.
    df = df.sort_index()
    df = df[~df.index.duplicated()]
    df = df.dropna(how="any")
    df = df.astype("float64")
    df.index.name = TIME_INDEX
    return df


def main():
    # Create a client for the MinIO server (S3 API, plain HTTP), with its
    # endpoint from MINIO_ENDPOINT (default localhost:9000, minio:9000 under
    # Docker Compose) and its access key and secret key from the environment.
    client = Minio(os.environ.get("MINIO_ENDPOINT", "localhost:9000"),
        access_key=os.environ.get("MINIO_ROOT_USER", "minioadmin"),
        secret_key=os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin"),
        secure=False,
    )

    payload = fetch_object(client, SOURCE_BUCKET, SOURCE_OBJECT)
    df = pd.read_parquet(io.BytesIO(payload))
    units = read_units(payload)

    print("Read", df.shape[0], "rows and", df.shape[1], "columns")
    df = clean(df)
    print("Kept", df.shape[0], "rows and", df.shape[1], "columns after cleaning")

    # Pass the units through untouched; skip the metadata if the source had
    # none rather than inventing an empty mapping.
    table = pa.Table.from_pandas(df)
    if units is not None:
        existing = table.schema.metadata or {}
        metadata = dict(existing)
        metadata[UNITS_KEY] = units
        table = table.replace_schema_metadata(metadata)

    # Serialize the table, then upload it as one Parquet object.
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    cleaned = buffer.getvalue()

    ensure_bucket(client, TARGET_BUCKET)
    client.put_object(
        TARGET_BUCKET, TARGET_OBJECT, io.BytesIO(cleaned),
        length=len(cleaned), content_type=CONTENT_TYPE,
    )
    print(
        SOURCE_OBJECT, "successfully cleaned as object",
        TARGET_OBJECT, "to bucket", TARGET_BUCKET,
    )
    if units is None:
        print("Source carried no units metadata;", "wrote the table without it")
    else:
        print(
            "Cleaned", df.shape[0], "rows and", df.shape[1], "columns;",
            "preserved units for", len(json.loads(units)), "channels",
        )


if __name__ == "__main__":
    try:
        main()
    except S3Error as exc:
        print("error occurred.", exc)
        raise SystemExit(1)
