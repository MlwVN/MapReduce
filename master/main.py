"""Master Job orchestrator — 2-phase version.

With mapper-side partitioning there is no longer a separate Grouper phase.
The Master runs MAP -> REDUCE and that's it. The legacy `is_grouped`
column was dropped in alembic migration 0002 — see services/manager/models.py.

Resume semantics: on restart, the Master reads the checkpoint and skips
any mapper/reducer indices that already finished. Safe because worker
output paths are deterministic per (job_id, index).

Required env vars (set by the Manager Service when it creates the Master
Job — see services/manager/k8s_launcher.py):

    JOB_ID
    NAMESPACE             WORKER_IMAGE
    NUM_MAPPERS           NUM_REDUCERS
    INPUT_BUCKET          INPUT_PATH
    MAPPER_BUCKET         MAPPER_PATH
    REDUCER_BUCKET        REDUCER_PATH
    INTERMEDIATE_BUCKET
    OUTPUT_BUCKET         OUTPUT_PATH
    MANAGER_URL           [MANAGER_TOKEN]
"""
import os
import sys
import time
import traceback
from typing import Dict, List, Set

from kubernetes import client, config

from common.checkpoint_client import CheckpointClient
from master.k8s_jobs import build_mapper_job, build_reducer_job
from master.speculation import stragglers_to_speculate


POLL_INTERVAL_SECONDS = 5
PHASE_TIMEOUT_SECONDS = 60 * 60


# ---- helpers -------------------------------------------------------------
def _load_kube() -> None:
    try:
        config.load_incluster_config()
    except config.ConfigException:
        config.load_kube_config()


def _create_idempotent(
    batch: client.BatchV1Api, namespace: str, job: client.V1Job
) -> None:
    """Create a Job, tolerating 409 Conflict so a restarted Master can
    re-enter the same phase without first deleting the old child Jobs."""
    try:
        batch.create_namespaced_job(namespace=namespace, body=job)
        print(f"[master] created {job.metadata.name}")
    except client.ApiException as e:
        if e.status == 409:
            print(f"[master] {job.metadata.name} already exists, reusing")
        else:
            raise


def _job_terminal_state(j: client.V1Job) -> str:
    """Authoritative terminal verdict. Relies on Job conditions rather than
    succeeded/failed counts so we respect `backoffLimit`."""
    for cond in j.status.conditions or []:
        if cond.type == "Complete" and cond.status == "True":
            return "succeeded"
        if cond.type == "Failed" and cond.status == "True":
            return "failed"
    return "running"


def _wait_for_jobs(
    batch: client.BatchV1Api,
    namespace: str,
    job_names: List[str],
    on_tick=None,
) -> Dict[str, bool]:
    """Block until every named Job reaches a terminal state.

    `on_tick`, if provided, is called once per poll iteration after the
    status checks but before the sleep. It receives the current set of
    still-pending job names and may add new entries to that set (e.g.
    speculative copies). Returning new names from on_tick causes the
    loop to start watching them too.
    """
    if not job_names:
        return {}
    results: Dict[str, bool] = {}
    pending = set(job_names)
    deadline = time.time() + PHASE_TIMEOUT_SECONDS

    while pending and time.time() < deadline:
        for name in list(pending):
            try:
                j = batch.read_namespaced_job_status(name=name, namespace=namespace)
            except client.ApiException as e:
                if e.status == 404:
                    print(f"[master] {name} disappeared, marking failed")
                    results[name] = False
                    pending.discard(name)
                    continue
                raise
            state = _job_terminal_state(j)
            if state == "succeeded":
                results[name] = True
                pending.discard(name)
                print(f"[master] {name} succeeded")
            elif state == "failed":
                results[name] = False
                pending.discard(name)
                print(f"[master] {name} failed")
        # Optional speculation hook. May add new entries to `pending`.
        if pending and on_tick is not None:
            try:
                added = on_tick(pending)
                if added:
                    pending.update(added)
            except Exception as e:
                # Speculation is best-effort — never let a bug in the
                # speculation logic kill the whole job.
                print(f"[master] on_tick error: {e}")
        if pending:
            time.sleep(POLL_INTERVAL_SECONDS)

    for name in pending:
        results[name] = False
        print(f"[master] {name} timed out after {PHASE_TIMEOUT_SECONDS}s")
    return results


def _make_speculation_hook(
    role: str,
    *,
    cp,
    batch,
    namespace: str,
    build_job,
    build_kwargs: dict,
    name_to_idx: Dict[str, int],
    now_fn=None,
):
    """Build an on_tick callback that speculates on stragglers.

    `build_job` is build_mapper_job or build_reducer_job. `build_kwargs`
    is everything except `index` (the speculation loop fills that in
    per-straggler). `name_to_idx` is the live mapping of K8s Job name
    -> worker index — the hook adds new (spec-name, idx) pairs to it
    so the outer phase function can attribute terminal results
    correctly.

    `now_fn` is a clock injection point for tests. If unset, the policy
    uses real wall time.

    The hook tracks `already_speculated` indices in a closure-local set
    so it never duplicates the same straggler twice in one phase.
    """
    already_speculated: Set[int] = set()

    def hook(_pending: set) -> List[str]:
        try:
            workers = cp.list_workers().get("workers", [])
        except Exception as e:
            print(f"[master] speculation: list_workers failed: {e}")
            return []
        kwargs = {}
        if now_fn is not None:
            kwargs["now"] = now_fn()
        stragglers = stragglers_to_speculate(
            workers, role, already_speculated=already_speculated, **kwargs
        )
        if not stragglers:
            return []
        added: List[str] = []
        for idx in stragglers:
            spec_job = build_job(index=idx, **build_kwargs)
            # Rename the K8s Job so it doesn't collide with the original.
            # Deterministic name lets a restarted Master find it via 409.
            original_name = spec_job.metadata.name
            spec_name = f"{original_name}-spec"
            spec_job.metadata.name = spec_name
            spec_job.metadata.labels["mr-speculative"] = "true"
            spec_job.spec.template.metadata.labels["mr-speculative"] = "true"
            _create_idempotent(batch, namespace, spec_job)
            name_to_idx[spec_name] = idx
            added.append(spec_name)
            already_speculated.add(idx)
            print(f"[master] speculating on straggler {role} {idx} -> {spec_name}")
        return added

    return hook


# ---- phases --------------------------------------------------------------
def _map_phase(batch, cfg, cp: CheckpointClient, already_done: set[int]) -> set[int]:
    cp.update(phase="MAPPING", status="MAPPING")
    to_run = [i for i in range(cfg["num_mappers"]) if i not in already_done]
    print(
        f"[master] map phase: running {to_run}, "
        f"skipping already-complete {sorted(already_done)}"
    )

    name_to_idx: Dict[str, int] = {}
    for i in to_run:
        job = build_mapper_job(
            job_id=cfg["job_id"],
            index=i,
            num_mappers=cfg["num_mappers"],
            num_reducers=cfg["num_reducers"],     # NEW — for inline partitioning
            input_bucket=cfg["input_bucket"],
            input_path=cfg["input_path"],
            input_chunk_prefix=cfg["input_chunk_prefix"],
            mapper_bucket=cfg["mapper_bucket"],
            mapper_path=cfg["mapper_path"],
            intermediate_bucket=cfg["intermediate_bucket"],
            image=cfg["image"],
            namespace=cfg["namespace"],
        )
        _create_idempotent(batch, cfg["namespace"], job)
        name_to_idx[job.metadata.name] = i
        # Per-worker tracking: stamp PENDING immediately on Job creation.
        # _wait_for_jobs will subsequently report COMPLETE / FAILED.
        # Wrapped in try/except so the legacy checkpoint flow keeps
        # working even if the new endpoint isn't available (e.g. Manager
        # rolled back to a version without the worker_status table).
        try:
            cp.update_worker(role="mapper", index=i, status="RUNNING")
        except Exception as e:
            print(f"[master] warning: update_worker(mapper {i}) failed: {e}")

    results = _wait_for_jobs(
        batch, cfg["namespace"], list(name_to_idx.keys()),
        on_tick=_make_speculation_hook(
            "mapper",
            cp=cp, batch=batch, namespace=cfg["namespace"],
            build_job=build_mapper_job,
            build_kwargs=dict(
                job_id=cfg["job_id"],
                num_mappers=cfg["num_mappers"],
                num_reducers=cfg["num_reducers"],
                input_bucket=cfg["input_bucket"],
                input_path=cfg["input_path"],
                input_chunk_prefix=cfg["input_chunk_prefix"],
                mapper_bucket=cfg["mapper_bucket"],
                mapper_path=cfg["mapper_path"],
                intermediate_bucket=cfg["intermediate_bucket"],
                image=cfg["image"],
                namespace=cfg["namespace"],
            ),
            name_to_idx=name_to_idx,
        ),
    )
    # Result accounting with speculation. Multiple K8s Job names may map
    # to the same worker index (the original + its speculative copy).
    # We collapse them: success wins. The loser's COMPLETE/FAILED report
    # is suppressed so worker_status doesn't end up with "FAILED" on a
    # worker that actually completed via its duplicate.
    completed = set(already_done)
    seen_idx_success: Set[int] = set()
    for name, ok in results.items():
        idx = name_to_idx[name]
        if idx in seen_idx_success:
            # Already won via the other copy — ignore this report.
            continue
        if ok:
            completed.add(idx)
            seen_idx_success.add(idx)
            try:
                cp.update_worker(role="mapper", index=idx, status="COMPLETE")
            except Exception as e:
                print(f"[master] warning: update_worker(mapper {idx}) failed: {e}")
    # Mark genuine failures (no copy of this index succeeded).
    for name, ok in results.items():
        idx = name_to_idx[name]
        if ok or idx in seen_idx_success:
            continue
        try:
            cp.update_worker(role="mapper", index=idx, status="FAILED")
        except Exception as e:
            print(f"[master] warning: update_worker(mapper {idx}) failed: {e}")

    cp.update(completed_mappers=sorted(completed))
    if len(completed) < cfg["num_mappers"]:
        failed = sorted({
            name_to_idx[n] for n, ok in results.items()
            if not ok and name_to_idx[n] not in seen_idx_success
        })
        raise RuntimeError(f"map phase failed: mappers {failed} did not succeed")

    # Grouping happens inline inside each mapper (improvement #2). The
    # legacy is_grouped column was dropped in alembic migration 0002 —
    # there's no separate phase to track anymore.
    return completed


def _reduce_phase(batch, cfg, cp: CheckpointClient, already_done: set[int]) -> set[int]:
    cp.update(phase="REDUCING", status="REDUCING")
    to_run = [i for i in range(cfg["num_reducers"]) if i not in already_done]
    print(
        f"[master] reduce phase: running {to_run}, "
        f"skipping already-complete {sorted(already_done)}"
    )

    name_to_idx: Dict[str, int] = {}
    for i in to_run:
        job = build_reducer_job(
            job_id=cfg["job_id"],
            index=i,
            num_mappers=cfg["num_mappers"],       # NEW — reducer reads from all mappers
            intermediate_bucket=cfg["intermediate_bucket"],
            reducer_bucket=cfg["reducer_bucket"],
            reducer_path=cfg["reducer_path"],
            output_bucket=cfg["output_bucket"],
            output_path=cfg["output_path"],
            image=cfg["image"],
            namespace=cfg["namespace"],
        )
        _create_idempotent(batch, cfg["namespace"], job)
        name_to_idx[job.metadata.name] = i
        try:
            cp.update_worker(role="reducer", index=i, status="RUNNING")
        except Exception as e:
            print(f"[master] warning: update_worker(reducer {i}) failed: {e}")

    results = _wait_for_jobs(
        batch, cfg["namespace"], list(name_to_idx.keys()),
        on_tick=_make_speculation_hook(
            "reducer",
            cp=cp, batch=batch, namespace=cfg["namespace"],
            build_job=build_reducer_job,
            build_kwargs=dict(
                job_id=cfg["job_id"],
                num_mappers=cfg["num_mappers"],
                intermediate_bucket=cfg["intermediate_bucket"],
                reducer_bucket=cfg["reducer_bucket"],
                reducer_path=cfg["reducer_path"],
                output_bucket=cfg["output_bucket"],
                output_path=cfg["output_path"],
                image=cfg["image"],
                namespace=cfg["namespace"],
            ),
            name_to_idx=name_to_idx,
        ),
    )
    # Same speculation-aware result accounting as the map phase.
    completed = set(already_done)
    seen_idx_success: Set[int] = set()
    for name, ok in results.items():
        idx = name_to_idx[name]
        if idx in seen_idx_success:
            continue
        if ok:
            completed.add(idx)
            seen_idx_success.add(idx)
            try:
                cp.update_worker(role="reducer", index=idx, status="COMPLETE")
            except Exception as e:
                print(f"[master] warning: update_worker(reducer {idx}) failed: {e}")
    for name, ok in results.items():
        idx = name_to_idx[name]
        if ok or idx in seen_idx_success:
            continue
        try:
            cp.update_worker(role="reducer", index=idx, status="FAILED")
        except Exception as e:
            print(f"[master] warning: update_worker(reducer {idx}) failed: {e}")

    cp.update(completed_reducers=sorted(completed))
    if len(completed) < cfg["num_reducers"]:
        failed = [name_to_idx[n] for n, ok in results.items() if not ok]
        raise RuntimeError(f"reduce phase failed: reducers {failed} did not succeed")
    return completed


# ---- entrypoint ----------------------------------------------------------
def _load_config() -> dict:
    required = [
        "JOB_ID", "NAMESPACE", "WORKER_IMAGE",
        "NUM_MAPPERS", "NUM_REDUCERS",
        "INPUT_BUCKET", "INPUT_PATH",
        "MAPPER_BUCKET", "MAPPER_PATH",
        "REDUCER_BUCKET", "REDUCER_PATH",
        "INTERMEDIATE_BUCKET",
        "OUTPUT_BUCKET", "OUTPUT_PATH",
        "MANAGER_URL",
    ]
    missing = [k for k in required if not os.environ.get(k)]
    if missing:
        raise SystemExit(f"missing required env vars: {missing}")
    return {
        "job_id": os.environ["JOB_ID"],
        "namespace": os.environ["NAMESPACE"],
        "image": os.environ["WORKER_IMAGE"],
        "num_mappers": int(os.environ["NUM_MAPPERS"]),
        "num_reducers": int(os.environ["NUM_REDUCERS"]),
        "input_bucket": os.environ["INPUT_BUCKET"],
        "input_path": os.environ["INPUT_PATH"],
        # Empty string when the Manager couldn't pre-split (legacy mode).
        # Mappers check this and fall back to download-and-slice.
        "input_chunk_prefix": os.environ.get("INPUT_CHUNK_PREFIX", ""),
        "mapper_bucket": os.environ["MAPPER_BUCKET"],
        "mapper_path": os.environ["MAPPER_PATH"],
        "reducer_bucket": os.environ["REDUCER_BUCKET"],
        "reducer_path": os.environ["REDUCER_PATH"],
        "intermediate_bucket": os.environ["INTERMEDIATE_BUCKET"],
        "output_bucket": os.environ["OUTPUT_BUCKET"],
        "output_path": os.environ["OUTPUT_PATH"],
    }


def main() -> None:
    cfg = _load_config()
    _load_kube()
    batch = client.BatchV1Api()
    cp = CheckpointClient(cfg["job_id"])

    try:
        state = cp.get()
    except Exception as e:
        print(f"[master] could not read checkpoint, starting fresh: {e}")
        state = {}

    done_mappers = set(state.get("completed_mappers") or [])
    done_reducers = set(state.get("completed_reducers") or [])

    try:
        _map_phase(batch, cfg, cp, done_mappers)
        _reduce_phase(batch, cfg, cp, done_reducers)
        cp.update(phase="COMPLETE", status="COMPLETE")
        print(f"[master] job {cfg['job_id']} COMPLETE")
    except Exception as e:
        traceback.print_exc()
        try:
            cp.update(status="FAILED", error_message=str(e))
        except Exception as e2:
            print(f"[master] additionally failed to report failure: {e2}")
        sys.exit(1)


if __name__ == "__main__":
    main()
