"""K8s Job operations the Manager performs: create, delete.

Create is used once at job submission. Delete is used by `mr cancel` and
cascades to every child worker job via the `mr-job-id` label.
"""
import os
from uuid import UUID

from kubernetes import client, config


def _load_kube() -> None:
    try:
        config.load_incluster_config()
    except config.ConfigException:
        config.load_kube_config()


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
    input_chunk_prefix: str = "",  # NEW: empty string = legacy mode
    mapper_bucket: str,
    mapper_path: str,
    reducer_bucket: str,
    reducer_path: str,
    intermediate_bucket: str,
    output_bucket: str,
    output_path: str,
    manager_url: str,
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
    """Create the Master Job, tolerating a pre-existing one (idempotent retry)."""
    _load_kube()
    batch = client.BatchV1Api()
    namespace = kwargs.get("namespace") or os.environ.get("MR_NAMESPACE", "default")
    kwargs["namespace"] = namespace
    job = build_master_job(job_id, **kwargs)
    try:
        batch.create_namespaced_job(namespace=namespace, body=job)
    except client.ApiException as e:
        if e.status != 409:
            raise
    return job.metadata.name


# ================================================================== delete
def delete_jobs_for(job_id: UUID, namespace: str) -> int:
    """Delete every K8s Job tagged with `mr-job-id=<job_id>`.

    This hits the master AND all mapper/reducer child Jobs in one call,
    because they all carry the same label. Propagation policy Background
    tells the K8s GC to clean up the owned pods asynchronously — we don't
    wait for that, so this returns quickly.

    Returns the number of K8s Job resources deleted. Returning 0 is not
    an error: the Jobs may already have been TTL-reaped, or the master
    may never have been created (failed at launch).
    """
    _load_kube()
    batch = client.BatchV1Api()
    label_selector = f"mr-job-id={job_id}"
    try:
        existing = batch.list_namespaced_job(
            namespace=namespace, label_selector=label_selector
        )
    except client.ApiException as e:
        if e.status == 404:
            return 0
        raise
    count = len(existing.items)
    if count == 0:
        return 0
    try:
        batch.delete_collection_namespaced_job(
            namespace=namespace,
            label_selector=label_selector,
            propagation_policy="Background",
            # grace_period_seconds=0 would be more aggressive; leave default.
        )
    except client.ApiException as e:
        if e.status != 404:
            raise
    return count
