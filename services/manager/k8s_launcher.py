"""K8s Job operations the Manager performs: create, delete.

Auth note: across kubernetes-client versions the in-cluster auth plumbing
(Configuration.auth_settings / api_key / refresh hooks) is inconsistent --
on some versions load_incluster_config() loads the token but the API
methods still emit requests with no Authorization header, which the API
server treats as system:anonymous (a misleading 403).

To be version-proof we do NOT rely on that plumbing. We build the API
client with the correct host + CA from the in-cluster environment, then
read the ServiceAccount token from its mounted file and inject the
Authorization header ourselves on every request via the ApiClient's
default header. This works identically on every client version.
"""
import os
from uuid import UUID

from kubernetes import client, config

# Standard in-cluster mount paths (set by the kubelet for every pod that
# has a ServiceAccount token, which the Manager does).
_SA_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"
_TOKEN_PATH = os.path.join(_SA_DIR, "token")
_CA_PATH = os.path.join(_SA_DIR, "ca.crt")


def _build_incluster_client() -> client.ApiClient:
    """Construct an ApiClient authenticated with the mounted SA token,
    bypassing the client library's (version-dependent) auth machinery."""
    host_ip = os.environ.get("KUBERNETES_SERVICE_HOST")
    host_port = os.environ.get("KUBERNETES_SERVICE_PORT", "443")
    if not host_ip:
        raise RuntimeError(
            "KUBERNETES_SERVICE_HOST is not set -- the Manager is not "
            "running inside a Kubernetes pod."
        )

    if not os.path.exists(_TOKEN_PATH):
        raise RuntimeError(
            f"ServiceAccount token not found at {_TOKEN_PATH} -- the pod "
            "has no SA token mounted (check automountServiceAccountToken)."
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
    # Inject the bearer token directly as a default header. This is what
    # every request will carry, regardless of client-version auth plumbing.
    api_client.set_default_header("Authorization", f"Bearer {token}")
    return api_client


def _get_batch_client() -> client.BatchV1Api:
    """Return a BatchV1Api client authenticated against the Kubernetes API."""
    if os.environ.get("MASTER_DEV_MODE"):
        print("[k8s_launcher] MASTER_DEV_MODE set -- using local kubeconfig")
        config.load_kube_config()
        return client.BatchV1Api()

    api_client = _build_incluster_client()
    print("[k8s_launcher] in-cluster client built with explicit bearer token")
    return client.BatchV1Api(api_client=api_client)


def master_job_name(job_id: UUID) -> str:
    return f"master-{job_id.hex}"


# ================================================================== create
def build_master_job(
    job_id: UUID,
    *,
    namespace: str,
    worker_image: str,
    num_mappers: int,
    num_reducers: int,
    input_bucket: str,
    input_path: str,
    input_chunk_prefix: str = "",
    mapper_bucket: str,
    mapper_path: str,
    reducer_bucket: str,
    reducer_path: str,
    intermediate_bucket: str,
    output_bucket: str,
    output_path: str,
    manager_url: str,
    **kwargs,
) -> client.V1Job:
    name = master_job_name(job_id)
    env = {
        "JOB_ID": str(job_id),
        "NAMESPACE": namespace,
        "WORKER_IMAGE": worker_image,
        "NUM_MAPPERS": str(num_mappers),
        "NUM_REDUCERS": str(num_reducers),
        "INPUT_BUCKET": input_bucket,
        "INPUT_PATH": input_path,
        "INPUT_CHUNK_PREFIX": input_chunk_prefix,
        "MAPPER_BUCKET": mapper_bucket,
        "MAPPER_PATH": mapper_path,
        "REDUCER_BUCKET": reducer_bucket,
        "REDUCER_PATH": reducer_path,
        "COMBINER_BUCKET": kwargs.get("combiner_bucket", ""),
        "COMBINER_PATH": kwargs.get("combiner_path", ""),
        "INTERMEDIATE_BUCKET": intermediate_bucket,
        "OUTPUT_BUCKET": output_bucket,
        "OUTPUT_PATH": output_path,
        "MANAGER_URL": manager_url,
    }

    container = client.V1Container(
        name="master",
        image=worker_image,
        image_pull_policy="IfNotPresent",
        command=["python", "-m", "master.main"],
        env=[client.V1EnvVar(name=k, value=v) for k, v in env.items()],
        env_from=[
            client.V1EnvFromSource(
                secret_ref=client.V1SecretEnvSource(name="sfs-credentials")
            )
        ],
        resources=client.V1ResourceRequirements(
            requests={"cpu": "100m", "memory": "256Mi"},
            limits={"cpu": "500m", "memory": "512Mi"},
        ),
        security_context=client.V1SecurityContext(
            run_as_non_root=True,
            run_as_user=1000,
            allow_privilege_escalation=False,
            capabilities=client.V1Capabilities(drop=["ALL"]),
        ),
    )

    return client.V1Job(
        api_version="batch/v1",
        kind="Job",
        metadata=client.V1ObjectMeta(
            name=name,
            namespace=namespace,
            labels={"mr-job-id": str(job_id), "mr-role": "master"},
        ),
        spec=client.V1JobSpec(
            backoff_limit=3,
            ttl_seconds_after_finished=86400,
            template=client.V1PodTemplateSpec(
                metadata=client.V1ObjectMeta(
                    labels={"mr-job-id": str(job_id), "mr-role": "master"}
                ),
                spec=client.V1PodSpec(
                    service_account_name="mr-master",
                    restart_policy="OnFailure",
                    containers=[container],
                ),
            ),
        ),
    )


def create_master_job(job_id: UUID, **kwargs) -> str:
    batch = _get_batch_client()
    namespace = kwargs.get("namespace") or os.environ.get("MR_NAMESPACE", "default")
    kwargs["namespace"] = namespace
    job = build_master_job(job_id, **kwargs)
    try:
        batch.create_namespaced_job(namespace=namespace, body=job)
    except client.ApiException as e:
        if e.status != 409:
            raise
    return job.metadata.name


def delete_jobs_for(job_id: UUID, namespace: str) -> int:
    batch = _get_batch_client()
    label_selector = f"mr-job-id={job_id}"
    try:
        existing = batch.list_namespaced_job(
            namespace=namespace, label_selector=label_selector
        )
    except client.ApiException as e:
        if e.status == 404:
            return 0
        raise

    if len(existing.items) == 0:
        return 0

    try:
        batch.delete_collection_namespaced_job(
            namespace=namespace,
            label_selector=label_selector,
            propagation_policy="Background",
        )
    except client.ApiException as e:
        if e.status != 404:
            raise
    return len(existing.items)