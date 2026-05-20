"""Thin wrapper around MinIO used by the Master and the worker jobs.

All MapReduce artifacts live under deterministic object paths keyed by JOB_ID
so that if a worker is restarted by Kubernetes it overwrites its own output
idempotently:

  intermediate/  jobs/{job_id}/intermediate/mapper-{NNNNN}.jsonl
  grouped/       jobs/{job_id}/grouped/partition-{NNNNN}.jsonl
  output/        {OUTPUT_PATH}/part-{NNNNN}.jsonl

Intermediate and grouped files use newline-delimited JSON (JSONL) — easy to
inspect, no schema negotiation, and cheap to stream. For the scale of a
student project this is fine; for anything larger you'd reach for a columnar
format (Parquet) or at least a length-prefixed binary format.
"""
import io
import json
import os
from typing import Iterable, Iterator, Dict, Any, List

from minio import Minio
from minio.error import S3Error


class SFSClient:
    def __init__(self) -> None:
        endpoint = os.environ["SFS_ENDPOINT"]          # e.g. minio.default.svc.cluster.local:9000
        access_key = os.environ["SFS_ACCESS_KEY"]
        secret_key = os.environ["SFS_SECRET_KEY"]
        secure = os.environ.get("SFS_SECURE", "false").lower() == "true"
        self.client = Minio(
            endpoint,
            access_key=access_key,
            secret_key=secret_key,
            secure=secure,
        )

    # ------------------------------------------------------------------ reads
    def get_text(self, bucket: str, obj: str) -> str:
        resp = self.client.get_object(bucket, obj)
        try:
            return resp.read().decode("utf-8")
        finally:
            resp.close()
            resp.release_conn()

    def get_bytes(self, bucket: str, obj: str) -> bytes:
        """Raw bytes — used by the codec module for binary intermediate
        formats (msgpack). For JSONL the codec asks for bytes too and
        decodes UTF-8 internally, so callers shouldn't reach for
        get_text on intermediate files."""
        resp = self.client.get_object(bucket, obj)
        try:
            return resp.read()
        finally:
            resp.close()
            resp.release_conn()

    def iter_jsonl(self, bucket: str, obj: str) -> Iterator[Dict[str, Any]]:
        """Yield decoded records from a JSONL object.

        Reads the whole object into memory and splits on newlines. This is fine
        for mapper outputs up to a few hundred MB; a production system would
        stream line-by-line over a chunked body.
        """
        text = self.get_text(bucket, obj)
        for line in text.splitlines():
            if line.strip():
                yield json.loads(line)

    def list_objects(self, bucket: str, prefix: str) -> List[str]:
        return [
            o.object_name
            for o in self.client.list_objects(bucket, prefix=prefix, recursive=True)
        ]

    # ----------------------------------------------------------------- writes
    def put_text(self, bucket: str, obj: str, text: str) -> None:
        data = text.encode("utf-8")
        self.client.put_object(
            bucket, obj, io.BytesIO(data), length=len(data), content_type="text/plain"
        )

    def put_bytes(self, bucket: str, obj: str, data: bytes) -> None:
        """Raw byte upload — used by codec-encoded intermediate files.
        Content-Type is application/octet-stream because msgpack output
        isn't text and we don't want a curious operator to `mc cat` it."""
        self.client.put_object(
            bucket, obj, io.BytesIO(data), length=len(data),
            content_type="application/octet-stream",
        )

    def put_jsonl(self, bucket: str, obj: str, records: Iterable[Dict[str, Any]]) -> int:
        buf = io.StringIO()
        count = 0
        for rec in records:
            buf.write(json.dumps(rec, ensure_ascii=False))
            buf.write("\n")
            count += 1
        self.put_text(bucket, obj, buf.getvalue())
        return count

    def ensure_bucket(self, bucket: str) -> None:
        try:
            if not self.client.bucket_exists(bucket):
                self.client.make_bucket(bucket)
        except S3Error as e:
            # Race: another worker created it between the check and the call.
            if e.code not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                raise
