# ingest_parquet_to_minio.py
#
# Pure-Python ingestion script.
# - Downloads a file from a URL
# - Derives MinIO path from URL
# - Replaces existing objects at that path
# - No Spark, no PyArrow
#
# Assumptions:
# - MinIO is S3-compatible
# - Bucket already exists
# - Credentials are static and explicit

import argparse
import os
import tempfile
import requests
from urllib.parse import urlparse

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

PROJECT_NAME = "NYC_DATA_ANALYSIS"

# -----------------------------
# MinIO configuration
# -----------------------------

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
MINIO_BUCKET = "raw"


# -----------------------------
# Helpers
# -----------------------------

def derive_object_prefix(url: str, add_folder: str = None) -> str:
    """
    Example:
    URL:
      https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet

    Resulting MinIO path:
      raw/cloudfront/trip-data/yellow_tripdata_2023-01.parquet
    """
    parsed = urlparse(url)
    # host = parsed.hostname.replace(".", "_") if parsed.hostname else 'host'
    path = parsed.path.lstrip("/")

    parts = path.split("/", 1)
    path_with_color = f"{parts[0]}/{add_folder}/{parts[1]}"

    # return f"{host}/{path}"
    return f"{PROJECT_NAME}/{path_with_color}" if add_folder else f"{PROJECT_NAME}/{path}"

def download_file(url: str, target_path: str) -> None:
    with requests.get(url, stream=True, timeout=120) as r:
        r.raise_for_status()
        with open(target_path, "wb") as f:
            for chunk in r.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    f.write(chunk)

def clear_existing_objects(s3, bucket: str, prefix: str) -> None:
    response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
    if "Contents" not in response:
        return

    delete_payload = {
        "Objects": [{"Key": obj["Key"]} for obj in response["Contents"]]
    }

    s3.delete_objects(Bucket=bucket, Delete=delete_payload)

def object_exists(s3, bucket, key) -> bool:
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "404":
            return False
        raise

# -----------------------------
# Main
# -----------------------------

def main(url: str, add_folder: str = None) -> None:
    object_key = derive_object_prefix(url, add_folder)

    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )

    # clear_existing_objects(
    #     s3,
    #     MINIO_BUCKET,
    #     os.path.dirname(object_key),
    # )

    if object_exists(s3, MINIO_BUCKET, object_key):
        print(f"SKIPPED: {object_key} already exists in MinIO")
        return False

    with tempfile.NamedTemporaryFile(delete=False) as tmp:
        tmp_path = tmp.name

    download_file(url, tmp_path)

    s3.upload_file(
        tmp_path,
        MINIO_BUCKET,
        object_key,
    )

    os.remove(tmp_path)

    print(f"Downloaded: {object_key}")
    print(f"s3a://{MINIO_BUCKET}/{object_key}")
    return True

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", required=True)
    parser.add_argument("--add_folder", required=False, default=None)
    args = parser.parse_args()

    main(args.url, args.add_folder)
