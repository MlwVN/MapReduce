"""Master entrypoint.

Runs inside the `master-{job_id}` K8s Job. Builds an authenticated
Kubernetes client and hands control to the Orchestrator.

Auth note: across kubernetes-client versions the in-cluster auth plumbing
is inconsistent -- on kubernetes 36.x, load_incluster_config() loads the
token but BatchV1Api() still emits requests with NO Authorization header,
so the API server treats them as system:anonymous (a misleading 403).

To be version-proof we build the client explicitly: take the in-cluster
host + CA, read the mounted ServiceAccount token, and inject the bearer
token directly as a default header. This is the same approach the Manager
uses in services/manager/k8s_launcher.py.
"""
import os

from kubernetes import client, config

from master.orchestrator import Orchestrator

_SA_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"
_TOKEN_PATH = os.path.join(_SA_DIR, "token")
_CA_PATH = os.path.join(_SA_DIR, "ca.crt")


def _build_batch_client() -> client.BatchV1Api:
    """Return a BatchV1Api authenticated against the Kubernetes API."""
    if os.environ.get("MASTER_DEV_MODE"):
        print("[master] DEV MODE: loading local kubeconfig")
        config.load_kube_config()
        return client.BatchV1Api()

    host_ip = os.environ.get("KUBERNETES_SERVICE_HOST")
    host_port = os.environ.get("KUBERNETES_SERVICE_PORT", "443")
    if not host_ip:
        raise RuntimeError(
            "KUBERNETES_SERVICE_HOST not set -- master is not running "
            "inside a Kubernetes pod."
        )
    if not os.path.exists(_TOKEN_PATH):
        raise RuntimeError(
            f"ServiceAccount token not found at {_TOKEN_PATH} -- the master "
            "pod has no SA token mounted."
        )

    with open(_TOKEN_PATH, "r") as f:
        token = f.read().strip()
    if not token:
        raise RuntimeError(f"ServiceAccount token file {_TOKEN_PATH} is empty.")

    cfg = client.Configuration()
    cfg.host = f"https://{host_ip}:{host_port}"
    if os.path.exists(_CA_PATH):
        cfg.ssl_ca_cert = _CA_PATH
        cfg.verify_ssl = True
    else:
        cfg.verify_ssl = False

    api_client = client.ApiClient(configuration=cfg)
    # Inject the bearer token directly -- version-independent, unlike the
    # client library's own auth_settings plumbing.
    api_client.set_default_header("Authorization", f"Bearer {token}")
    print("[master] in-cluster k8s client built with explicit bearer token")
    return client.BatchV1Api(api_client=api_client)


def main():
    batch = _build_batch_client()

    # Env vars passed in by the Manager Service (see k8s_launcher.build_master_job).
    cfg = {
        "job_id": os.environ["JOB_ID"],
        "namespace": os.environ["NAMESPACE"],
        "num_mappers": int(os.environ["NUM_MAPPERS"]),
        "num_reducers": int(os.environ["NUM_REDUCERS"]),
        "image": os.environ["WORKER_IMAGE"],
        "input_bucket": os.environ["INPUT_BUCKET"],
        "input_path": os.environ["INPUT_PATH"],
        "input_chunk_prefix": os.environ.get("INPUT_CHUNK_PREFIX", ""),
        "mapper_bucket": os.environ["MAPPER_BUCKET"],
        "mapper_path": os.environ["MAPPER_PATH"],
        "reducer_bucket": os.environ["REDUCER_BUCKET"],
        "reducer_path": os.environ["REDUCER_PATH"],
        "combiner_bucket": os.environ.get("COMBINER_BUCKET", ""),
        "combiner_path": os.environ.get("COMBINER_PATH", ""),
        "intermediate_bucket": os.environ["INTERMEDIATE_BUCKET"],
        "output_bucket": os.environ["OUTPUT_BUCKET"],
        "output_path": os.environ["OUTPUT_PATH"],
    }

    orchestrator = Orchestrator(batch, cfg)
    orchestrator.orchestrate()


if __name__ == "__main__":
    main()