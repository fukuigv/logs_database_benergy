"""Silver stage: decode the raw MDF4 log from bronze into a Parquet table.

Bronze holds the .mf4 file byte-for-byte, so nothing in it is queryable without
asammdf. This stage reads that object straight out of MinIO, decodes every
channel with asammdf, and writes a single Parquet object to silver. The time
base is left as it was recorded (elapsed seconds starting around 21.356 s) and
the per-channel units are carried over as JSON in the Parquet schema metadata,
because Parquet has no native unit type.
"""
import io
import json
import os

import pyarrow as pa
import pyarrow.parquet as pq
from asammdf import MDF
from minio import Minio
from minio.error import S3Error

# The medallion layers this stage sits between.
SOURCE_BUCKET = "bronze"
TARGET_BUCKET = "silver"

# The raw log produced by the ingest stage
SOURCE_OBJECT = "autoX_fsae_v2.mf4"

# The decoded table this stage produces
TARGET_OBJECT = "autoX_fsae_v2.parquet"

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
    # Read the whole object into memory; the log is small enough and the
    # decoding step needs random access anyway.
    response = client.get_object(bucket, name)
    try:
        return io.BytesIO(response.read())
    finally:
        response.close()
        response.release_conn()


def decode_units(mdf, columns):
    # Units live on the MDF signal objects, not in the dataframe, and asammdf
    # reports None for channels that were recorded without one.
    units = {}
    for name in columns:
        unit = mdf.get(name).unit
        if unit is not None:
            units[name] = unit
    return units


def main():
    # Create a client for the MinIO server (S3 API, plain HTTP), with its
    # endpoint from MINIO_ENDPOINT (default localhost:9000, minio:9000 under
    # Docker Compose) and its access key and secret key from the environment.
    client = Minio(os.environ.get("MINIO_ENDPOINT", "localhost:9000"),
        access_key=os.environ.get("MINIO_ROOT_USER", "minioadmin"),
        secret_key=os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin"),
        secure=False,
    )

    # Decode the raw log in place: time_from_zero=False keeps the original
    # ~21.356 s start instead of re-basing the index to 0.
    raw = fetch_object(client, SOURCE_BUCKET, SOURCE_OBJECT)
    with MDF(raw) as mdf:
        df = mdf.to_dataframe(time_from_zero=False)
        df.index.name = "time_s"
        df = df.sort_index()
        units = decode_units(mdf, df.columns)

    # Attach the units to the schema so the gold stage can pass them on. Merge
    # into the existing metadata rather than replacing it: pa.Table.from_pandas
    # stores the pandas index description under b"pandas", and dropping it
    # makes pd.read_parquet lose the time_s index.
    table = pa.Table.from_pandas(df)
    metadata = dict(table.schema.metadata or {})
    metadata[UNITS_KEY] = json.dumps(units).encode()
    table = table.replace_schema_metadata(metadata)

    # Serialize the table, then upload it as one Parquet object.
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    payload = buffer.getvalue()

    ensure_bucket(client, TARGET_BUCKET)
    client.put_object(
        TARGET_BUCKET, TARGET_OBJECT, io.BytesIO(payload),
        length=len(payload), content_type=CONTENT_TYPE,
    )
    print(
        SOURCE_OBJECT, "successfully decoded as object",
        TARGET_OBJECT, "to bucket", TARGET_BUCKET,
    )
    print(
        "Decoded", df.shape[0], "rows and", df.shape[1], "channels;",
        "captured units for", len(units), "channels",
    )


if __name__ == "__main__":
    try:
        main()
    except S3Error as exc:
        print("error occurred.", exc)
        raise SystemExit(1)
