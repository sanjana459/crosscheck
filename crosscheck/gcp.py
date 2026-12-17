"""Small GCS / BigQuery helpers used when CC_GCS_BUCKET is set.

Credentials come from Application Default Credentials
(`gcloud auth application-default login` on a laptop).
"""
from functools import lru_cache
from pathlib import Path

from crosscheck import config


@lru_cache(maxsize=1)
def storage_client():
    from google.cloud import storage
    return storage.Client(project=config.GCP_PROJECT)


@lru_cache(maxsize=1)
def bq_client():
    from google.cloud import bigquery
    return bigquery.Client(project=config.GCP_PROJECT, location=config.GCP_REGION)


def bucket():
    return storage_client().bucket(config.BUCKET)


def uri(prefix: str) -> str:
    return f"gs://{config.BUCKET}/{prefix.strip('/')}"


def upload_bytes_once(prefix: str, name: str, data: bytes) -> str:
    """Create a new object, never overwrite one. if_generation_match=0 makes GCS refuse
    the write if the name already exists, and an object only becomes visible once the
    whole upload has finished, so readers never see half a file."""
    blob = bucket().blob(f"{prefix.strip('/')}/{name}")
    blob.upload_from_string(data, content_type="application/octet-stream", if_generation_match=0)
    return f"gs://{config.BUCKET}/{blob.name}"


def upload_file(local: Path, prefix: str, name: str | None = None) -> str:
    blob = bucket().blob(f"{prefix.strip('/')}/{name or Path(local).name}")
    blob.upload_from_filename(str(local))
    return f"gs://{config.BUCKET}/{blob.name}"


def upload_dir(local: Path, prefix: str) -> list:
    delete_prefix(prefix)
    return [upload_file(f, prefix, str(f.relative_to(local))) for f in sorted(Path(local).rglob("*")) if f.is_file()]


def list_names(prefix: str) -> list:
    return [b.name for b in storage_client().list_blobs(config.BUCKET, prefix=prefix.strip("/") + "/")]


def delete_prefix(prefix: str) -> int:
    blobs = list(storage_client().list_blobs(config.BUCKET, prefix=prefix.strip("/") + "/"))
    for b in blobs:
        b.delete()
    return len(blobs)


def download_prefix(prefix: str, local: Path) -> int:
    """Mirror gs://bucket/prefix/ into a fresh local folder."""
    import shutil
    local = Path(local)
    if local.exists():
        shutil.rmtree(local)
    n = 0
    p = prefix.strip("/") + "/"
    for b in storage_client().list_blobs(config.BUCKET, prefix=p):
        if b.name.endswith("/"):
            continue
        dst = local / b.name[len(p):]
        dst.parent.mkdir(parents=True, exist_ok=True)
        b.download_to_filename(str(dst))
        n += 1
    local.mkdir(parents=True, exist_ok=True)
    return n
