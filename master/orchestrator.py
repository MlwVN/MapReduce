"""Master orchestrator: runs the MAPPING phase then the REDUCING phase.

Completion detection reads the actual Kubernetes Job objects (the Master
already holds a BatchV1Api client and every worker Job is labelled with
mr-job-id / mr-role / mr-index). K8s Job status is the source of truth.

Fault tolerance
---------------
The Master Job is created with restartPolicy=OnFailure / backoffLimit>0,
so if the Master pod dies (node eviction, OOM, crash, manual kill) K8s
restarts it and `orchestrate()` runs again from the top. To make that
restart cheap and correct, the Master RESUMES instead of redoing work:

  1. On startup it reads the checkpoint (GET /manager/jobs/{id}/checkpoint)
     to learn which phase was reached and which worker indices already
     finished.
  2. It also reconciles against live K8s Job objects -- a worker Job that
     already SUCCEEDED counts as done even if the checkpoint write was
     lost when the Master died mid-update.
  3. run_phase() skips launching workers that are already complete, and
     adopts (does not duplicate) worker Jobs that still exist -- a 409 on
     create is treated as "already there".
  4. If the checkpoint says the MAPPING phase already finished, the whole
     mapping phase is skipped and the Master jumps to REDUCING.

The result: killing and restarting the Master converges to the same
output, re-running only the work that had not yet completed.
"""
import time

from master.k8s_jobs import build_mapper_job, build_reducer_job
from master.speculation import stragglers_to_speculate
from common.checkpoint_client import CheckpointClient


class Orchestrator:
    def __init__(self, batch_client, cfg):
        self.batch = batch_client
        self.cfg = cfg
        self.namespace = cfg["namespace"]
        self.job_id = cfg["job_id"]
        self.checkpoint = CheckpointClient(cfg["job_id"])

    # ----------------------------------------------------------------- util
    def _safe_checkpoint(self, **kwargs) -> None:
        """Checkpoint updates are best-effort -- a transient Manager error
        must never crash the Master or stall the phase."""
        try:
            self.checkpoint.update(**kwargs)
        except Exception as e:
            print(f"[Master] checkpoint update failed (non-fatal): {e}")

    def _safe_worker(self, role, index, status, error_message=None) -> None:
        try:
            self.checkpoint.update_worker(
                role=role, index=index, status=status,
                error_message=error_message,
            )
        except Exception as e:
            print(f"[Master] worker update failed (non-fatal): {e}")

    def _read_checkpoint(self) -> dict:
        """Read the persisted checkpoint. Best-effort: on a brand-new job,
        or if the Manager is briefly unavailable, return an empty resume
        state so the Master simply starts from the beginning."""
        try:
            cp = self.checkpoint.get()
            print(
                f"[Master] checkpoint loaded: phase={cp.get('phase')} "
                f"completed_mappers={cp.get('completed_mappers')} "
                f"completed_reducers={cp.get('completed_reducers')}"
            )
            return cp
        except Exception as e:
            print(f"[Master] no usable checkpoint ({e}) -- starting fresh")
            return {}

    def _list_phase_jobs(self, role: str) -> list:
        """Return the K8s Job objects for this job_id + role."""
        selector = f"mr-job-id={self.job_id},mr-role={role}"
        resp = self.batch.list_namespaced_job(
            namespace=self.namespace, label_selector=selector
        )
        return resp.items

    @staticmethod
    def _job_index(job) -> int:
        return int((job.metadata.labels or {}).get("mr-index", -1))

    @staticmethod
    def _job_state(job) -> str:
        """Map a K8s Job's status to COMPLETE / FAILED / RUNNING."""
        st = job.status
        if st is not None and st.succeeded and st.succeeded > 0:
            return "COMPLETE"
        if st is not None and st.failed and st.failed > 0:
            return "FAILED"
        return "RUNNING"

    def _completed_from_k8s(self, role: str) -> set:
        """Indices whose worker Job has already SUCCEEDED in K8s.

        This is the authoritative resume signal: even if the checkpoint
        write was lost when the Master died, a Job that K8s recorded as
        succeeded is genuinely done and must not be re-run."""
        done = set()
        for job in self._list_phase_jobs(role):
            idx = self._job_index(job)
            if idx >= 0 and self._job_state(job) == "COMPLETE":
                done.add(idx)
        return done

    # ---------------------------------------------------------------- phase
    def run_phase(self, role, count, build_fn, already_done=None):
        phase_map = {"mapper": "MAPPING", "reducer": "REDUCING"}
        phase_name = phase_map.get(role.lower(), "RUNNING")
        print(f"[Master] Starting {phase_name} Phase ({count} {role}s)")
        self._safe_checkpoint(phase=phase_name)

        # Merge resume hints: checkpoint-reported completions UNION the
        # set of worker Jobs K8s already shows as succeeded.
        already_done = set(already_done or set())
        already_done |= self._completed_from_k8s(role)
        if already_done:
            print(
                f"[Master] resume: {role} indices {sorted(already_done)} "
                f"already complete -- skipping their launch"
            )

        # Launch the worker Jobs. Skip indices already complete. A 409
        # means the Job still exists (Master restarted mid-phase) -- adopt
        # it rather than failing or duplicating.
        from kubernetes import client as _k8s_client
        for i in range(count):
            if i in already_done:
                self._safe_worker(role, i, "COMPLETE")
                continue
            job = build_fn(index=i, **self.cfg)
            try:
                self.batch.create_namespaced_job(
                    namespace=self.namespace, body=job
                )
                self._safe_worker(role, i, "RUNNING")
            except _k8s_client.ApiException as e:
                if e.status != 409:
                    raise
                print(f"[Master] {role} {i} already exists -- adopting it")

        self.wait_for_completion(role, count, build_fn)
        print(f"[Master] {phase_name} Phase Complete")

    def wait_for_completion(self, role, count, build_fn):
        print(f"[Master] Waiting for {count} {role} job(s) to complete...")
        already_speculated = set()
        reported_done = set()

        while True:
            jobs = self._list_phase_jobs(role)

            # Collapse per-index state. A speculative copy shares the
            # index label, so if ANY job for an index succeeded, that
            # index is COMPLETE.
            state_by_index = {}
            for job in jobs:
                idx = self._job_index(job)
                if idx < 0:
                    continue
                state = self._job_state(job)
                prev = state_by_index.get(idx)
                if prev == "COMPLETE" or state == "COMPLETE":
                    state_by_index[idx] = "COMPLETE"
                elif prev == "RUNNING" or state == "RUNNING":
                    state_by_index[idx] = "RUNNING"
                else:
                    state_by_index[idx] = state

            completed_indices = sorted(
                i for i, s in state_by_index.items() if s == "COMPLETE"
            )
            failed_indices = [
                i for i, s in state_by_index.items() if s == "FAILED"
            ]

            # Push progress to the Manager (best-effort, for mr watch).
            for i in completed_indices:
                if i not in reported_done:
                    self._safe_worker(role, i, "COMPLETE")
                    reported_done.add(i)
            if role.lower() == "mapper":
                self._safe_checkpoint(completed_mappers=completed_indices)
            else:
                self._safe_checkpoint(completed_reducers=completed_indices)

            print(
                f"[Master] {role} progress: "
                f"{len(completed_indices)}/{count} complete"
                + (f", {len(failed_indices)} failed" if failed_indices else "")
            )

            if len(completed_indices) >= count:
                return

            # If a worker has exhausted its retries and FAILED with no
            # COMPLETE sibling, the phase cannot finish -- fail loudly.
            hard_failed = [
                i for i in failed_indices if i not in completed_indices
            ]
            if hard_failed:
                msg = (
                    f"{role} worker(s) {hard_failed} failed permanently "
                    f"(K8s Job backoffLimit exhausted)"
                )
                print(f"[Master] {msg}")
                for i in hard_failed:
                    self._safe_worker(role, i, "FAILED", error_message=msg)
                self._safe_checkpoint(status="FAILED", error_message=msg)
                raise RuntimeError(msg)

            # Speculative execution for stragglers. Build worker dicts in
            # the shape speculation.stragglers_to_speculate expects.
            worker_view = []
            for job in jobs:
                idx = self._job_index(job)
                if idx < 0:
                    continue
                st = job.status
                worker_view.append({
                    "role": role.lower(),
                    "index": idx,
                    "status": self._job_state(job),
                    "started_at": st.start_time if st else None,
                    "finished_at": st.completion_time if st else None,
                    "duration_seconds": (
                        (st.completion_time - st.start_time).total_seconds()
                        if st and st.start_time and st.completion_time
                        else None
                    ),
                })

            stragglers = stragglers_to_speculate(
                worker_view, role=role.lower(),
                already_speculated=already_speculated,
            )
            for straggler_idx in stragglers:
                print(f"[Master] {role} {straggler_idx} slow -- speculating")
                already_speculated.add(straggler_idx)
                try:
                    spec_job = build_fn(index=straggler_idx, **self.cfg)
                    spec_job.metadata.name += f"-spec-{int(time.time())}"
                    self.batch.create_namespaced_job(
                        namespace=self.namespace, body=spec_job
                    )
                except Exception as spec_err:
                    print(f"[Master] speculative clone failed: {spec_err}")

            time.sleep(5)

    # ------------------------------------------------------------ top level
    def orchestrate(self):
        try:
            # --- Resume logic --------------------------------------------
            # Read any persisted checkpoint so a restarted Master skips
            # work that already finished instead of redoing the job.
            cp = self._read_checkpoint()
            prior_phase = (cp.get("phase") or "").upper()
            done_mappers = set(cp.get("completed_mappers") or [])
            done_reducers = set(cp.get("completed_reducers") or [])

            if prior_phase == "COMPLETE":
                print("[Master] checkpoint says job already COMPLETE -- nothing to do")
                self._safe_checkpoint(phase="COMPLETE", status="COMPLETE")
                print("[Master] Job Complete")
                return

            self._safe_checkpoint(status="RUNNING")

            # MAPPING phase -- skip entirely if the checkpoint shows we
            # already moved past it.
            if prior_phase in ("REDUCING", "COMPLETE"):
                print("[Master] resume: MAPPING phase already done -- skipping")
            else:
                self.run_phase(
                    "mapper", self.cfg["num_mappers"], build_mapper_job,
                    already_done=done_mappers,
                )

            # REDUCING phase -- resume partially-completed reducers.
            self.run_phase(
                "reducer", self.cfg["num_reducers"], build_reducer_job,
                already_done=done_reducers,
            )

            self._safe_checkpoint(phase="COMPLETE", status="COMPLETE")
            print("[Master] Job Complete")
        except Exception as e:
            print(f"[Master] Job FAILED: {e}")
            self._safe_checkpoint(status="FAILED", error_message=str(e))
            raise