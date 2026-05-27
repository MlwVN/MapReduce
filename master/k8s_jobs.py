"""K8s Job spec builders for the Master's child jobs.

Two builders now instead of three — the Grouper is gone because mappers
partition inline. See `workers/mapper.py` and `workers/reducer.py` for the
new contract.

All worker jobs share one hardened pod template: non-root, dropped caps,
automountServiceAccountToken=false (workers MUST NOT be able to hit the
K8s API), resource limits, envFrom a `sfs-credentials` Secret.
"""
from kubernetes import client


def _env(values: dict) -> list:
    return [client.V1EnvVar(name=k, value=str(v)) for k, v in values.items()]


def _worker_container(name: str, image: str, cmd: list[str], env: dict) -> client.V1Container:
    """Worker pod container template — read-only rootfs + tmpfs scratch.

    Hardening rationale:
      - read_only_root_filesystem: a malicious user script can't write
        anywhere except the explicitly-mounted tmpfs volumes. Combined
        with the seccomp profile in `_job` and the NetworkPolicy from
        k8s/40-networkpolicy.yaml, this is the third leg of the worker
        sandbox stool.
      - tmpfs at /tmp: user_script.py uses tempfile.mkstemp() to write
        the loaded mapper.py before importlib reads it. That has to land
        somewhere writable. tmpfs (in-memory) is bounded by sizeLimit so
        a runaway script can't fill the node's local disk either.
      - tmpfs at /home/mr/.cache: pip / Python writes __pycache__ here
        on first import. Without this, importing the user script crashes
        with PermissionError on the read-only fs.
    """
    return client.V1Container(
        name=name,
        image=image,
        image_pull_policy="IfNotPresent",
        command=cmd,
        env=_env(env),
        env_from=[
            client.V1EnvFromSource(
                secret_ref=client.V1SecretEnvSource(name="sfs-credentials")
            )
        ],
        resources=client.V1ResourceRequirements(
            requests={"cpu": "100m", "memory": "256Mi"},
            limits={"cpu": "1000m", "memory": "1Gi"},
            # Bound the writable scratch so a malicious script can't
            # OOM-kill its own pod by filling /tmp.
        ),
        security_context=client.V1SecurityContext(
            run_as_non_root=True,
            run_as_user=1000,
            allow_privilege_escalation=False,
            read_only_root_filesystem=True,
            capabilities=client.V1Capabilities(drop=["ALL"]),
        ),
        volume_mounts=[
            client.V1VolumeMount(name="tmp", mount_path="/tmp"),
            client.V1VolumeMount(name="cache", mount_path="/home/mr/.cache"),
        ],
    )


def _worker_volumes() -> list:
    """tmpfs volumes mounted into every worker pod. Sized small —
    user scripts shouldn't need GBs of scratch."""
    return [
        client.V1Volume(
            name="tmp",
            empty_dir=client.V1EmptyDirVolumeSource(
                medium="Memory", size_limit="64Mi"
            ),
        ),
        client.V1Volume(
            name="cache",
            empty_dir=client.V1EmptyDirVolumeSource(
                medium="Memory", size_limit="32Mi"
            ),
        ),
    ]


def _job(
    name: str,
    namespace: str,
    container: client.V1Container,
    labels: dict,
    backoff_limit: int = 3,
    ttl_seconds_after_finished: int = 3600,
    active_deadline_seconds: int = 1800,  # NEW: 30-minute per-worker hard cap
) -> client.V1Job:
    """Build a Job with sensible defaults.

    `active_deadline_seconds` is set on the Job spec so a stuck worker
    pod is killed by Kubernetes itself, instead of blocking the Master's
    phase timeout (1h) for the entire run. 30 minutes is generous for
    individual mapper/reducer pods on student-scale data; tune per
    deployment via the build_*_job kwarg.
    """
    return client.V1Job(
        api_version="batch/v1",
        kind="Job",
        metadata=client.V1ObjectMeta(name=name, namespace=namespace, labels=labels),
        spec=client.V1JobSpec(
            backoff_limit=backoff_limit,
            ttl_seconds_after_finished=ttl_seconds_after_finished,
            active_deadline_seconds=active_deadline_seconds,
            template=client.V1PodTemplateSpec(
                metadata=client.V1ObjectMeta(
                    labels=labels,
                    annotations={
                        # Apply the runtime-default seccomp profile to every
                        # worker pod. Blocks ~44 syscalls including ptrace,
                        # mount, kexec — see #9. Annotation form works on
                        # K8s 1.19+ and is supported even when the pod spec
                        # securityContext.seccompProfile field is not set.
                        "seccomp.security.alpha.kubernetes.io/pod": "runtime/default",
                    },
                ),
                spec=client.V1PodSpec(
                    restart_policy="OnFailure",
                    containers=[container],
                    volumes=_worker_volumes(),
                    automount_service_account_token=False,
                    # Modern seccomp field (K8s 1.19+, GA in 1.25). Belt
                    # and braces with the annotation above for older clusters.
                    security_context=client.V1PodSecurityContext(
                        seccomp_profile=client.V1SeccompProfile(type="RuntimeDefault"),
                        run_as_non_root=True,
                        run_as_user=1000,
                        fs_group=1000,
                    ),
                ),
            ),
        ),
    )


# ------------------------------------------------------------------- mapper
def build_mapper_job(
    job_id: str,
    index: int,
    num_mappers: int,
    num_reducers: int,            # NEW
    input_bucket: str,
    input_path: str,
    mapper_bucket: str,
    mapper_path: str,
    intermediate_bucket: str,
    image: str,
    namespace: str,
    input_chunk_prefix: str = "",  # NEW: empty = legacy mode
    **kwargs,  # <-- Added to handle config unpacking safety!
) -> client.V1Job:
    name = f"mapper-{job_id}-{index}"
    env = {
        "JOB_ID": job_id,
        "MAPPER_INDEX": index,
        "NUM_MAPPERS": num_mappers,
        "NUM_REDUCERS": num_reducers,
        "INPUT_BUCKET": input_bucket,
        "INPUT_PATH": input_path,
        "INPUT_CHUNK_PREFIX": input_chunk_prefix,
        "MAPPER_BUCKET": mapper_bucket,
        "MAPPER_PATH": mapper_path,
        "INTERMEDIATE_BUCKET": intermediate_bucket,
    }
    container = _worker_container(
        "mapper", image, ["python", "-m", "workers.mapper"], env
    )
    labels = {
        "mr-job-id": job_id,
        "mr-role": "mapper",
        "mr-index": str(index),
    }
    return _job(name, namespace, container, labels)


# ------------------------------------------------------------------ reducer
def build_reducer_job(
    job_id: str,
    index: int,
    num_mappers: int,             # NEW — reducer reads from every mapper
    intermediate_bucket: str,
    reducer_bucket: str,
    reducer_path: str,
    output_bucket: str,
    output_path: str,
    image: str,
    namespace: str,
    **kwargs,  # <-- Added to handle config unpacking safety!
) -> client.V1Job:
    name = f"reducer-{job_id}-{index}"
    env = {
        "JOB_ID": job_id,
        "REDUCER_INDEX": index,
        "NUM_MAPPERS": num_mappers,
        "INTERMEDIATE_BUCKET": intermediate_bucket,
        "REDUCER_BUCKET": reducer_bucket,
        "REDUCER_PATH": reducer_path,
        "OUTPUT_BUCKET": output_bucket,
        "OUTPUT_PATH": output_path,
    }
    container = _worker_container(
        "reducer", image, ["python", "-m", "workers.reducer"], env
    )
    labels = {
        "mr-job-id": job_id,
        "mr-role": "reducer",
        "mr-index": str(index),
    }
    return _job(name, namespace, container, labels)
