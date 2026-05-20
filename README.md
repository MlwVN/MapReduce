# MapReduce Platform

Full implementation of the distributed systems design doc: a MapReduce
execution engine on Kubernetes, plus the User/Auth/Manager microservices
and a Typer CLI that drives the whole thing.

## Layout

```
mapreduce/
├── Dockerfile                    worker image (master + mapper + reducer)
├── docker-compose.yaml           local dev stack (no K8s required)
├── DEPLOYMENT.md                 docker-compose and Kubernetes how-to
├── requirements.txt              all Python deps
├── pytest.ini
│
├── cli/mr_cli.py                 Typer CLI (login, submit-*, status)
│
├── services/
│   ├── user/                     public FastAPI (JWT-guarded)
│   ├── auth/                     FastAPI for verify + token (passlib + jose)
│   └── manager/                  FastAPI, SQLAlchemy, creates K8s Jobs
│
├── master/
│   ├── main.py                   2-phase orchestrator
│   └── k8s_jobs.py               V1Job builders (mapper, reducer)
│
├── workers/
│   ├── mapper.py                 mapper + inline hash partitioning
│   └── reducer.py                reads from all mappers, merges, reduces
│
├── common/
│   ├── partition.py              shared deterministic partitioner
│   ├── sfs_client.py             MinIO wrapper
│   ├── checkpoint_client.py      HTTP client for Manager /checkpoint
│   └── user_script.py            user mapper.py / reducer.py loader
│
├── k8s/                          full manifest set (namespace/RBAC/secrets/
│                                  postgres/minio/services/networkpolicy)
│
├── tests/unit/                   34 tests, 100% passing
│   ├── test_partition.py         determinism, uniformity, edge cases
│   ├── test_chunk_range.py       input-slicing correctness
│   ├── test_mapreduce_e2e.py     full mapper→reducer loop with fake SFS
│   └── test_manager_api.py       list/status/cancel + race protection
│
├── scripts/
│   ├── init-multiple-dbs.sh      postgres init for compose
│   └── smoke-test.sh             end-to-end smoke test
│
└── examples/
    ├── word_count_mapper.py
    └── word_count_reducer.py
```

## Execution model

```
   INPUT (SFS)
      │
      ▼
  ┌────────────┐  N parallel mapper pods, each reads a slice of the input,
  │  mappers   │  pulls user mapper.py, hash-partitions emitted records
  └────────────┘  into M buckets, writes ONE FILE PER (partition, mapper):
      │              jobs/{id}/intermediate/partition-{PI}/mapper-{MI}.jsonl
      │
      ▼
  ┌────────────┐  M parallel reducer pods, each reads every mapper's
  │  reducers  │  contribution to its assigned partition, merge-groups
  └────────────┘  values by key, pulls user reducer.py, writes:
                     {OUTPUT_PATH}/part-{RI}.jsonl
```

**No Grouper.** Mappers partition inline. The old single-pod Grouper is gone
(see "Design notes" #2 below — this used to be the biggest bottleneck and
SPOF in the system).

## Contract for user scripts

**mapper.py**

```python
def map(key, value):      # key = line number, value = line text
    yield (out_key, out_value)
```

**reducer.py**

```python
def reduce(key, values):
    return aggregated_value          # common case
    # OR
    yield (out_key, out_value)       # one-to-many reductions
```

See `examples/word_count_mapper.py` + `examples/word_count_reducer.py` for
a working end-to-end example. `tests/unit/test_mapreduce_e2e.py` runs the
full loop against an in-memory fake SFS and asserts the output matches a
hand-computed reference.

## CLI reference

```
mr login                            authenticate and cache the JWT         (FR1)
mr submit-data   <path>             upload a dataset to SFS                 (FR2)
mr submit-mapper <path>             upload a mapper.py                      (FR3)
mr submit-reducer <path>            upload a reducer.py                     (FR3)
mr submit-job -m N -r M \           submit a MapReduce job                  (FR4)
              --output-path PATH
mr list [--status S] [-n 20]        list your jobs, newest first
mr status <id> [-v]                 show a job's phase + completed workers
mr watch  <id> [-i 3]               poll until the job terminates
mr cancel <id> [-y]                 cancel a running job
```

The CLI caches the JWT and pending artifact locations in
`~/.config/mr-cli/config.json` (chmod 600). `submit-job` consumes whatever
`submit-data`, `submit-mapper`, `submit-reducer` most recently uploaded,
then clears those so the next job starts fresh.

## HTTP API reference

Public-facing (User Service):

```
POST   /api/login                    LoginRequest  -> LoginResponse
POST   /api/data                     ?size&filename -> UploadInstructions
POST   /api/mappers                  ?size&filename -> UploadInstructions
POST   /api/reducers                 ?size&filename -> UploadInstructions
POST   /api/jobs                     JobSubmitRequest -> JobSubmitResponse
GET    /api/jobs                     ?status&limit&offset -> JobListResponse
GET    /api/jobs/{id}                                    -> Job (full)
GET    /api/jobs/{id}/status                             -> JobStatus (combined)
DELETE /api/jobs/{id}                                    -> JobCancelResponse
```

Every `/api/jobs*` endpoint is JWT-guarded and scopes to the token's
`uid` claim. Cross-user access returns **404** (not 403) to avoid
leaking whether the target job exists.

## How a submission flows through the system

```
  CLI (Typer)                      ← user runs `mr submit-job`
    │
    ▼  HTTPS + JWT
  User Service (FastAPI, public)
    │
    ├──► Auth Service  (internal)  ← /auth/verify, /auth/token
    │
    └──► Manager Service (internal)
            │
            ├──► PostgreSQL   (jobs + checkpoints tables)
            │
            ├──► MinIO/SFS    (allocate, presigned URLs)
            │
            └──► Kubernetes API
                    │
                    ▼ creates
                 Master Job  ───► polls /checkpoint to resume on restart
                    │
                    ▼ creates child Jobs
              Mapper Jobs  (parallel, inline hash partitioning)
                    │
                    ▼ direct
              Reducer Jobs (parallel, each pulls its partition from every mapper)
                    │
                    ▼
                 SFS output
```

## Checkpoint semantics

The Master is the **single writer** to the `checkpoints` table. Workers do
not talk to the Manager — they succeed/fail via their K8s Job status,
which the Master watches. This avoids the JSONB lost-update hazard of N
mapper pods appending concurrently.

On restart after a pod crash, the Master reads the checkpoint, builds the
sets of already-completed mapper/reducer indices, and skips them when
recreating the phase. Worker output paths are deterministic per
`(job_id, index)`, so a retried pod overwrites its own previous output
and never leaves half-written orphans.

The `is_grouped` column from the design doc is preserved but is now
informational only — it's set to `True` when the map phase completes
because grouping happens inline inside each mapper. The doc's valid
statuses (`PENDING, MAPPING, GROUPING, REDUCING, COMPLETE, FAILED`) are
still all valid values; `GROUPING` is just never written by the current
orchestrator.

---

## Design notes / questionable choices

Keep these in mind for the write-up. Items 2, 3, 7 and 8 were fixed during
the refactor; I've left them here (struck through in spirit) so the full
evolution is documented.

### 1. Two levels of orchestration (Manager Service **and** Master Job)

The design has the Manager Service create a Master K8s Job whose sole
purpose is to create more K8s Jobs. The Manager could do all that itself.
Keeping the Master as a separate pod buys fate-sharing with the workload
and isolation from the Manager's other responsibilities (the Manager is
still serving announce/checkpoint requests for other jobs while the
Master babysits one specific execution). But it doubles the number of
things that can crash and doubles the retry logic. Defensible; mention
it explicitly.

### 2. ~~The Grouper is a single pod~~ **FIXED**

~~The design doc calls for one Grouper Job that pulls all intermediate
Mapper outputs into a single pod's RAM.~~

Removed. Mappers now hash-partition inline and write M files each;
reducers pull their partition directly from every mapper. No shuffle
bottleneck, no SPOF on the shuffle phase. The `is_grouped` column is
still written for schema compatibility but doesn't gate anything.

Unit tests in `tests/unit/test_mapreduce_e2e.py` verify:
  - Mappers partition inline and reducers merge correctly
  - Every key in reducer i's output actually hashes to partition i
  - Empty partitions (M > unique keys) are handled
  - Re-running a mapper is idempotent (deterministic output paths)

### 3. `completed_mappers` as a JSONB array in Postgres

`completed_mappers` is a JSONB array. Any read-modify-write on it has a
lost-update hazard if more than one writer touches it. **We commit to
single-writer semantics: only the Master writes the checkpoint row.**
Workers report via K8s Job status, not HTTP. Documented explicitly in
`services/manager/main.py`.

If you ever need multi-writer, switch to a per-worker row table keyed by
`(job_id, role, index)`.

### 4. Executing arbitrary user Python inside worker pods

Workers pull a `.py` file from SFS and `importlib.exec_module` it. The
design doc is silent on sandboxing. This implementation layers:

- `automountServiceAccountToken: false` on worker pods — they can't hit
  the K8s API.
- `runAsNonRoot`, dropped caps, resource limits (in `master/k8s_jobs.py`).
- A NetworkPolicy (`k8s/40-networkpolicy.yaml`) blocking everything
  except DNS, MinIO, and the Manager Service.

What's still missing: a sandboxed container runtime (gVisor / Kata).
Worth a sentence in the write-up.

### 5. Input chunking is "download the whole file, slice by line range"

Each mapper currently downloads the entire input file and processes its
line range. 10 mappers × 1 GB input = 10 GB moved. Good enough for a
demo. The fix is to pre-split in the Manager when the data is uploaded,
or in a pre-split step in the Master. Called out as future work.

### 6. Intermediate format

JSONL. Easy to debug, 2–5× bigger than a packed format. Fine for the
project.

### 7. ~~`POST /manager/jobs/{job_id}/checkpoint` for both reads and writes~~ **FIXED**

`GET /manager/jobs/{job_id}/checkpoint` was added to the Manager API. The
Master calls it on startup to resume.

### 8. ~~No liveness for running workers~~ **partial**

Workers are still detected only via Job terminal conditions. Phase
timeout is 1 hour. If you care about faster fault detection, set
`activeDeadlineSeconds` on the worker Job spec.

---

## Tests

```bash
pip install -r requirements.txt pytest
python -m pytest tests/ -v
```

Expected: **34 passed**. No external services required — the e2e tests
use an in-memory fake SFS.

## Running the whole system

See `DEPLOYMENT.md` for both:
- **docker-compose** local dev (login, upload, and announce flow work;
  job submission fails at the K8s step as expected)
- **Kubernetes** full deployment with worker job execution
