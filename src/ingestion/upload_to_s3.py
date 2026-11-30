import os
import boto3

try:
    from ..config import S3_BUCKET_NAME, S3_PROCESSED_PREFIX
except ImportError:  # Airflow puts src/ on sys.path and imports ingestion.*
    from config import S3_BUCKET_NAME, S3_PROCESSED_PREFIX


class LazyS3Client:
    """Create the boto3 S3 client only when an upload actually runs."""

    def __init__(self):
        self._client = None

    def _get_client(self):
        if self._client is None:
            self._client = boto3.client("s3")
        return self._client

    def upload_file(self, *args, **kwargs):
        return self._get_client().upload_file(*args, **kwargs)


# Re-use a single lazy S3 client; importing this module must not require AWS.
s3_client = LazyS3Client()


def upload_csv_to_s3(
    local_csv_path: str,
    bucket: str | None = None,
    key: str | None = None,
) -> str:
    """
    Upload a local CSV file to S3.

    If bucket/key are not provided, it will use:
      - S3_BUCKET_NAME from src.config
      - S3_PROCESSED_PREFIX + filename
    Returns the full s3://... uri.
    """
    if bucket is None:
        bucket = S3_BUCKET_NAME

    if key is None:
        filename = os.path.basename(local_csv_path)
        key = f"{S3_PROCESSED_PREFIX}/{filename}"

    print(f"▶ Uploading {local_csv_path} -> s3://{bucket}/{key}")
    s3_client.upload_file(local_csv_path, bucket, key)
    print(f"✅ Uploaded to s3://{bucket}/{key}")

    return f"s3://{bucket}/{key}"
