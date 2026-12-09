"""Ingest stage: upload the raw ASAM MDF4 log to the MinIO bronze bucket.

Bronze is the raw layer, so this script stores the .mf4 file exactly as it was
produced, without touching its contents. Decoding (reading channels with
asammdf, building tables, etc.) belongs to the later silver stage.
"""
import os

from minio import Minio
from minio.error import S3Error

# Raw logs land in bronze; silver and gold are filled by later stages.
BUCKET = "bronze"

# The raw log to upload, resolved relative to this script's location
SOURCE_FILE = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "data", "autoX_fsae_v2.mf4"
)

# The filename the source file takes on the MinIO server
OBJECT_NAME = "autoX_fsae_v2.mf4"


def main():
    # Fail loudly if the conversion step has not produced the log yet.
    if not os.path.isfile(SOURCE_FILE):
        raise FileNotFoundError("raw log not found:", SOURCE_FILE)

    # Create a client for the MinIO server (S3 API, plain HTTP), with its
    # endpoint from MINIO_ENDPOINT (default localhost:9000, minio:9000 under
    # Docker Compose) and its access key and secret key from the environment.
    client = Minio(os.environ.get("MINIO_ENDPOINT", "localhost:9000"),
        access_key=os.environ.get("MINIO_ROOT_USER", "minioadmin"),
        secret_key=os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin"),
        secure=False,
    )

    # Make the bucket if it doesn't exist.
    if not client.bucket_exists(BUCKET):
        client.make_bucket(BUCKET)
        print("Created bucket", BUCKET)
    else:
        print("Bucket", BUCKET, "already exists")

    # Upload the raw log, renaming it in the process
    client.fput_object(
        BUCKET, OBJECT_NAME, SOURCE_FILE,
        content_type="application/octet-stream",
    )
    print(
        SOURCE_FILE, "successfully uploaded as object",
        OBJECT_NAME, "to bucket", BUCKET,
    )


if __name__ == "__main__":
    try:
        main()
    except S3Error as exc:
        print("error occurred.", exc)
        raise SystemExit(1)
