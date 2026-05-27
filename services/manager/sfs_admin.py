"""SFS allocation helper used by the Manager's /announce/* endpoints.

Rather than streaming upload bytes through FastAPI, the Manager hands out
**presigned PUT URLs**. The client (CLI → User Service) uploads directly to
MinIO. This keeps the API servers stateless and cheap, and matches the
design doc's "returns the SFS upload instructions" wording.
"""
import os
import uuid
from datetime import timedelta
from typing import Literal

from minio import Minio


# Bucket layout. Having one bucket per artifact type makes lifecycle rules
# and IAM policies simpler than a single shared bucket.
BUCKET_DATA = os.environ.get("SFS_BUCKET_DATA", "mr-data")
BUCKET_MAPPERS = os.environ.get("SFS_BUCKET_MAPPERS", "mr-mappers")
BUCKET_REDUCERS = os.environ.get("SFS_BUCKET_REDUCERS", "mr-reducers")
BUCKET_INTERMEDIATE = os.environ.get("SFS_BUCKET_INTERMEDIATE", "mr-intermediate")
BUCKET_OUTPUT = os.environ.get("SFS_BUCKET_OUTPUT", "mr-output")

ALL_BUCKETS = (
    BUCKET_DATA,
    BUCKET_MAPPERS,
    BUCKET_REDUCERS,
    BUCKET_INTERMEDIATE,
    BUCKET_OUTPUT,
)

UPLOAD_URL_TTL = timedelta(hours=1)

ArtifactKind = Literal["data", "mapper", "reducer"]


def _client() -> Minio:
    """Client used for bucket admin (create/check) — talks to MinIO over
    the in-cluster endpoint."""
    return Minio(
        os.environ["SFS_ENDPOINT"],
        access_key=os.environ["SFS_ACCESS_KEY"],
        secret_key=os.environ["SFS_SECRET_KEY"],
        secure=os.environ.get("SFS_SECURE", "false").lower() == "true",
    )


def _presign_client() -> Minio:
    """MinIO client used ONLY to generate presigned upload URLs.

    SigV4 signatures cover the `host` header, so a presigned URL is valid
    ONLY for the exact host it was signed against -- you cannot sign for
    one host and upload to another. The CLI runs on the developer's laptop
    and reaches MinIO via `kubectl port-forward svc/minio 9000:9000`, so we
    MUST presign against that public endpoint (localhost:9000 by default).

    `region` is passed explicitly so the client never makes a live
    region-discovery call to the (from the manager pod, unreachable)
    public endpoint -- that lookup is what caused the earlier 502.
    """
    public_endpoint = os.environ.get("SFS_PUBLIC_ENDPOINT", "localhost:9000")
    return Minio(
        public_endpoint,
        access_key=os.environ["SFS_ACCESS_KEY"],
        secret_key=os.environ["SFS_SECRET_KEY"],
        secure=os.environ.get("SFS_PUBLIC_SECURE", "false").lower() == "true",
        region=os.environ.get("SFS_REGION", "us-east-1"),
    )


def ensure_buckets() -> None:
    """Create the standard buckets if missing. Called once on startup."""
    c = _client()
    for bucket in ALL_BUCKETS:
        if not c.bucket_exists(bucket):
            c.make_bucket(bucket)


def _bucket_for(kind: ArtifactKind) -> str:
    return {
        "data": BUCKET_DATA,
        "mapper": BUCKET_MAPPERS,
        "reducer": BUCKET_REDUCERS,
    }[kind]


def allocate_upload(
    kind: ArtifactKind, user_id: str, filename: str | None
) -> tuple[str, str, str, int]:
    """Reserve an SFS path and return a presigned PUT URL for it.

    Returns (bucket, object_path, upload_url, expires_in_seconds).

    Object layout: users/{user_id}/{kind}/{uuid}[-{filename}]. The UUID
    prevents collisions when the same user uploads two files with the same
    name; keeping the filename in the path is just a debugging aid.
    """
    bucket = _bucket_for(kind)
    token = uuid.uuid4().hex
    safe = (filename or "").replace("/", "_").replace("..", "_")
    tail = f"{token}-{safe}" if safe else token
    object_path = f"users/{user_id}/{kind}/{tail}"

    # Presign against the PUBLIC endpoint -- the URL is only valid for the
    # host it is signed against, and that host must match where the CLI
    # actually PUTs (the localhost:9000 port-forward).
    url = _presign_client().presigned_put_object(
        bucket, object_path, expires=UPLOAD_URL_TTL
    )
    return bucket, object_path, url, int(UPLOAD_URL_TTL.total_seconds())