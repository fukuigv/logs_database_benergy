# file_uploader.py MinIO Python SDK example
import os

from minio import Minio
from minio.error import S3Error

# One bucket per medallion layer: bronze for raw logs, silver and gold are
# filled by later transform stages, so this script only uploads to bronze.
BUCKETS = ("bronze", "silver", "gold")

def ensure_bucket(client, name):
    # Make the bucket if it doesn't exist.
    found = client.bucket_exists(name)
    if not found:
        client.make_bucket(name)
        print("Created bucket", name)
    else:
        print("Bucket", name, "already exists")

def main():
    # Create a client for the MinIO server (S3 API, plain HTTP), with its
    # endpoint from MINIO_ENDPOINT (default localhost:9000, minio:9000 under
    # Docker Compose) and its access key and secret key from the environment.
    client = Minio(os.environ.get("MINIO_ENDPOINT", "localhost:9000"),
        access_key=os.environ.get("MINIO_ROOT_USER", "minioadmin"),
        secret_key=os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin"),
        secure=False,
    )

    # The file to upload, resolved relative to this script's location
    source_file = os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "data", "test-file.txt"
    )

    # The filename the source file takes on the MinIO server
    destination_file = "my-test-file.txt"

    # Provision the medallion layers up front; uploads only land in bronze.
    for bucket_name in BUCKETS:
        ensure_bucket(client, bucket_name)

    # Upload the raw log, renaming it in the process
    client.fput_object(
        "bronze", destination_file, source_file,
    )
    print(
        source_file, "successfully uploaded as object",
        destination_file, "to bucket", "bronze",
    )

if __name__ == "__main__":
    try:
        main()
    except S3Error as exc:
        print("error occurred.", exc)
